import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WriteResultsToMongo {

  // MongoDB configuration
  val MongoUri = "mongodb://localhost:27017"
  val MongoDatabase = "cardsignal_test"

  val TransactionsCollection = "transactions"
  val AlertsCollection = "alerts"
  val WindowsCollection = "window_counts"

  val TransactionsCheckpoint = "checkpoints/t11-transactions"
  val WindowsCheckpoint = "checkpoints/t11-windows"

  val DemoBlockedCard = "0-0"
  val BlockedCardAlertType = "blocked_card"

  // Temporary T09 integration point.
  // Demo mode treats one known card as blocked.
  // Replace this function with the actual T09 implementation.
  def confirmAlerts(
      transactions: DataFrame,
      demo: Boolean
  ): DataFrame = {

    val confirmed =
      if (demo) {
        col("card_id") === DemoBlockedCard
      } else {
        lit(false)
      }

    transactions.withColumn(
      "confirmed_alert",
      confirmed
    )
  }

  // Write documents using their deterministic IDs.
  // Existing documents are replaced instead of duplicated.
  def writeToMongo(
      rows: DataFrame,
      collection: String,
      database: String
  ): Unit = {

    rows.write
      .format("mongodb")
      .option("connection.uri", MongoUri)
      .option("database", database)
      .option("collection", collection)
      .option("idFieldList", "_id")
      .option("operationType", "replace")
      .option("upsertDocument", "true")
      .mode("append")
      .save()
  }

  // Store every valid transaction.
  // Create blocked-card alerts only for confirmed matches.
  def writeTransactionsAndAlerts(
      batch: DataFrame,
      database: String
  ): Unit = {

    batch.persist()

    try {

      val transactions = batch.select(
        col("transaction_id").as("_id"),
        col("transaction_id"),
        col("card_id"),
        col("event_time"),
        col("confirmed_alert")
      )

      val alerts = batch
        .filter(col("confirmed_alert") === true)
        .select(
          concat(
            col("transaction_id"),
            lit(s":$BlockedCardAlertType")
          ).as("_id"),
          col("transaction_id"),
          col("card_id"),
          lit(BlockedCardAlertType).as("alert_type")
        )

      writeToMongo(
        transactions,
        TransactionsCollection,
        database
      )

      writeToMongo(
        alerts,
        AlertsCollection,
        database
      )

    } finally {
      batch.unpersist()
    }
  }

  // Give each card/window combination a stable ID.
  // Updated counts replace the previous window document.
  def writeWindows(
      batch: DataFrame,
      database: String
  ): Unit = {

    val windows = batch
      .select(
        col("card_id"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("count"),
        col("high_activity")
      )
      .withColumn(
        "_id",
        concat(
          col("card_id"),
          lit(":"),
          col("window_start").cast("long"),
          lit(":"),
          col("window_end").cast("long")
        )
      )

    writeToMongo(
      windows,
      WindowsCollection,
      database
    )
  }

  // Run independent streaming queries for transactions
  // and window counts, each with its own checkpoint.
  def main(args: Array[String]): Unit = {

    val demo = args.contains("--demo-blocklist")

    val spark = WindowCounts.createSession(
      "CardSignal MongoDB Results"
    )

    val checkpointSuffix =
      if (demo) "-demo" else ""

    if (demo) {
      println(
        s"DEMO MODE: Card $DemoBlockedCard is treated as blocked."
      )
    } else {
      println(
        "T09 not integrated yet. Blocked-card alerts disabled."
      )
    }

    try {

      val transactions =
        WindowCounts.readTransactions(spark)

      val confirmedTransactions =
        confirmAlerts(transactions, demo)

      // Query 1: Individual transactions and alerts.
      confirmedTransactions.writeStream
        .outputMode("append")
        .option(
          "checkpointLocation",
          TransactionsCheckpoint + checkpointSuffix
        )
        .foreachBatch {
          (batch: DataFrame, batchId: Long) =>

            writeTransactionsAndAlerts(
              batch,
              MongoDatabase
            )

            println(
              s"Transactions and alerts saved: batch $batchId"
            )
        }
        .start()

      // Query 2: Aggregated five-minute window counts.
      val windowedCardCounts =
        WindowCounts.countPerWindow(transactions)

      windowedCardCounts.writeStream
        .outputMode("update")
        .option(
          "checkpointLocation",
          WindowsCheckpoint + checkpointSuffix
        )
        .foreachBatch {
          (batch: DataFrame, batchId: Long) =>

            writeWindows(
              batch,
              MongoDatabase
            )

            println(
              s"Window counts saved: batch $batchId"
            )
        }
        .start()

      spark.streams.awaitAnyTermination()

    } finally {
      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}