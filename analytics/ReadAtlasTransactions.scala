package analytics

import io.github.cdimascio.dotenv.Dotenv
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.StructType

import java.nio.file.{Files, Path, StandardCopyOption}
import java.time.LocalDate
import scala.util.Using

/**
 * Analyzes stored CardSignal transactions and exports dashboard CSVs.
 */
object ReadAtlasTransactions {

  def main(args: Array[String]): Unit = {

    // =====================================================================
    // 0. Connection settings and SparkSession
    // =====================================================================
    val env = Dotenv.configure().directory("./data").load()
    val mongoUri = env.get("MONGODB_URI")
    val database = env.get("MONGODB_DATABASE")

    require(Option(mongoUri).exists(_.trim.nonEmpty), "Set MONGODB_URI in data/.env")
    require(Option(database).exists(_.trim.nonEmpty), "Set MONGODB_DATABASE in data/.env")

    // Optional inclusive UTC dates in YYYY-MM-DD format.
    val startDate = Option(env.get("ANALYTICS_START_DATE")).map(_.trim).filter(_.nonEmpty)
      .map(value => LocalDate.parse(value))
    val endDate = Option(env.get("ANALYTICS_END_DATE")).map(_.trim).filter(_.nonEmpty)
      .map(value => LocalDate.parse(value))
    require(
      startDate.forall(start => endDate.forall(end => !start.isAfter(end))),
      "ANALYTICS_START_DATE must be on or before ANALYTICS_END_DATE"
    )

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("CardSignal transaction analytics")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {
      // ===================================================================
      // 1. Read the transactions and alerts collections
      // ===================================================================
      // Use the streaming writer's field types. Older documents may have
      // nulls for fields that were absent when the document was written.
      val schema = new StructType()
        .add("transaction_id", "string")
        .add("card_id", "string")
        .add("event_time", "timestamp")
        .add("bloom_match", "boolean")
        .add("exact_check", "string")
        .add("confirmed_alert", "boolean")

      val transactions = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "transactions")
        .schema(schema)
        .load()

      // Read stored blocked-card alerts from MongoDB.
      val alertSchema = new StructType()
        .add("transaction_id", "string")
        .add("card_id", "string")
        .add("alert_type", "string")

      val alerts = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "alerts")
        .schema(alertSchema)
        .load()

      // ===================================================================
      // 2. Register the DataFrame and select usable transactions
      // ===================================================================
      transactions.createOrReplaceTempView("stored_transactions")
      alerts.createOrReplaceTempView("stored_alerts")

      val startFilter = startDate.map(date => s"AND TO_DATE(event_time) >= DATE '$date'").getOrElse("")
      val endFilter = endDate.map(date => s"AND TO_DATE(event_time) <= DATE '$date'").getOrElse("")
      val validTransactions = spark.sql(
        s"""SELECT transaction_id, card_id, event_time, bloom_match, exact_check, confirmed_alert
          |FROM stored_transactions
          |WHERE TRIM(transaction_id) <> ''
          |  AND TRIM(card_id) <> ''
          |  AND event_time IS NOT NULL
          |  $startFilter
          |  $endFilter""".stripMargin).cache()
      validTransactions.createOrReplaceTempView("valid_transactions")

      // ===================================================================
      // 3. Spark SQL queries
      // ===================================================================
      // 3a. Summary metrics for the selected date range.
      val summary = spark.sql(
        """SELECT COUNT(*) AS total_transactions,
          |       COUNT(CASE WHEN confirmed_alert THEN 1 END) AS confirmed_blocked_card_alerts,
          |       COUNT(DISTINCT CASE WHEN confirmed_alert THEN card_id END) AS distinct_alerted_cards
          |FROM valid_transactions""".stripMargin)
      println(s"Stored transactions analyzed: ${summary.first().getLong(0)}")

      // Verify that each confirmed transaction has exactly one stored alert.
      val alertAudit = spark.sql(
        """WITH blocked_alerts AS (
          |  SELECT transaction_id, card_id, COUNT(*) AS alert_count
          |  FROM stored_alerts
          |  WHERE alert_type = 'blocked_card'
          |  GROUP BY transaction_id, card_id
          |)
          |SELECT COUNT(*) AS confirmed_transactions,
          |       COUNT(CASE WHEN a.alert_count = 1 THEN 1 END) AS matched_once,
          |       COUNT(CASE WHEN a.alert_count IS NULL THEN 1 END) AS missing_alerts,
          |       COUNT(CASE WHEN a.alert_count > 1 THEN 1 END) AS multiple_matches
          |FROM valid_transactions t
          |LEFT JOIN blocked_alerts a
          |  ON t.transaction_id = a.transaction_id
          |  AND t.card_id = a.card_id
          |WHERE t.confirmed_alert = TRUE""".stripMargin)

      println("Blocked-card alert audit:")
      alertAudit.show(false)

      // Stop after the audit when CSV export is not requested.
      if (args.contains("--audit-only")) return

      // 3b. Combined chart series. Leave alerts blank when no decisions exist.
      val dailyActivity = spark.sql(
        """SELECT TO_DATE(event_time) AS date,
          |       COUNT(*) AS transaction_count,
          |       CASE WHEN COUNT(confirmed_alert) > 0
          |            THEN COUNT(CASE WHEN confirmed_alert THEN 1 END)
          |       END AS alert_count
          |FROM valid_transactions
          |GROUP BY TO_DATE(event_time)
          |ORDER BY date""".stripMargin)

      val monthlyActivity = spark.sql(
        """SELECT TRUNC(TO_DATE(event_time), 'MONTH') AS month_start,
          |       COUNT(*) AS transaction_count,
          |       CASE WHEN COUNT(confirmed_alert) > 0
          |            THEN COUNT(CASE WHEN confirmed_alert THEN 1 END)
          |       END AS alert_count
          |FROM valid_transactions
          |GROUP BY TRUNC(TO_DATE(event_time), 'MONTH')
          |ORDER BY month_start""".stripMargin)

      // 3c. Most active cards in the selected date range.
      val topCards = spark.sql(
        """SELECT card_id, COUNT(*) AS transaction_count
          |FROM valid_transactions
          |GROUP BY card_id
          |ORDER BY transaction_count DESC, card_id
          |LIMIT 10""".stripMargin)

      // 3d. Confirmed alert details. Format event time in the UTC session zone.
      val confirmedAlerts = spark.sql(
        """SELECT CONCAT(REPLACE(CAST(event_time AS STRING), ' ', 'T'), 'Z') AS event_time,
          |       card_id, transaction_id,
          |       CASE WHEN exact_check = 'BLOCKED' THEN 'Exact blocklist match'
          |            ELSE 'Confirmed blocked-card alert'
          |       END AS reason,
          |       bloom_match, exact_check
          |FROM valid_transactions
          |WHERE confirmed_alert = TRUE
          |ORDER BY valid_transactions.event_time DESC, transaction_id""".stripMargin)

      // 3e. Transaction and alert counts in five-minute windows.
      val fiveMinuteActivity = spark.sql(
        """SELECT
          |  DATE_FORMAT(w.start, 'yyyy-MM-dd HH:mm:ss') AS window_start,
          |  DATE_FORMAT(w.end, 'yyyy-MM-dd HH:mm:ss') AS window_end,
          |  COUNT(*) AS transaction_count,
          |  CASE WHEN COUNT(confirmed_alert) > 0
          |       THEN COUNT(CASE WHEN confirmed_alert THEN 1 END)
          |  END AS alert_count
          |FROM (
          |  SELECT WINDOW(event_time, '5 minutes') AS w, confirmed_alert
          |  FROM valid_transactions
          |)
          |GROUP BY w
          |ORDER BY window_start""".stripMargin)

      val dailyTransactions = dailyActivity.select("date", "transaction_count").orderBy("date")
      val dailyBlockedAlerts = dailyActivity.where("alert_count IS NOT NULL")
        .select("date", "alert_count").orderBy("date")

      // ===================================================================
      // 4. Export chart-ready CSV files
      // ===================================================================
      val output = Files.createDirectories(Path.of("analytics", "results").toAbsolutePath)

      writeCsv(dailyTransactions, output.resolve("daily_transactions.csv"))
      writeCsv(topCards, output.resolve("top_cards.csv"))
      writeCsv(dailyBlockedAlerts, output.resolve("daily_blocked_alerts.csv"))
      writeCsv(summary, output.resolve("dashboard_summary.csv"))
      writeCsv(dailyActivity, output.resolve("daily_activity.csv"))
      writeCsv(monthlyActivity, output.resolve("monthly_activity.csv"))
      writeCsv(confirmedAlerts, output.resolve("confirmed_alerts.csv"))
      writeCsv(fiveMinuteActivity, output.resolve("five_minute_activity.csv"))

      println(s"CSV files saved to $output")
    } finally {
      spark.stop()
    }
  }

  // Write the query results directly to one UTF-8 CSV file.
  private def writeCsv(data: DataFrame, target: Path): Unit = {
    val staging = Files.createTempFile(target.getParent, ".csv-", ".tmp")

    try {
      Using.resource(Files.newBufferedWriter(staging)) { writer =>
        writer.write(data.columns.mkString(","))
        writer.newLine()

        val rows = data.toLocalIterator()
        while (rows.hasNext) {
          val fields = rows.next().toSeq.map {
            case null => ""
            case value => "\"" + value.toString.replace("\"", "\"\"") + "\""
          }
          writer.write(fields.mkString(","))
          writer.newLine()
        }
      }

      Files.move(staging, target, StandardCopyOption.REPLACE_EXISTING)
    } finally {
      Files.deleteIfExists(staging)
    }
  }
}
