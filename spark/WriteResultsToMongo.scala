package spark


import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WriteResultsToMongo {
  private val env = io.github.cdimascio.dotenv.Dotenv.configure().directory("./data").load()
  val MongoUri = env.get("MONGODB_URI")
  val MongoDatabase = env.get("MONGODB_DATABASE")

  val TransactionsCollection = "transactions"
  val AlertsCollection = "alerts"
  val WindowsCollection = "window_counts"

  // Check Bloom filter matches against the exact blocklist.
  def confirmAlerts(transactions: DataFrame, demo: Boolean): DataFrame = {
    val blockedCards = if (demo) {
      Set("0-0")
    } else {
      val path = "/cardsignal/bloom/blocked_cards_reference.json"
      val stream = Option(classOf[cardsignal.bloom.BlockedCardChecker].getResourceAsStream(path))
        .getOrElse(throw new IllegalStateException(s"Missing Bloom reference: $path"))

      scala.util.Using.resource(stream) { input =>
        val json = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8)
        ujson.read(json)("blocked_card_ids").arr.map(_.str).toSet
      }
    }

    val checker = new cardsignal.bloom.BlockedCardChecker(blockedCards)
    val checkCard = udf((cardId: String) => checker.check(cardId))

    transactions
      .withColumn("card_check", checkCard(col("card_id")))
      .withColumn("bloom_match", col("card_check.bloomMatch"))
      .withColumn("exact_check", col("card_check.exactCheck"))
      .withColumn("confirmed_alert", col("card_check.confirmedAlert"))
      .drop("card_check")
  }

  // Replace existing documents instead of creating duplicates.
  def writeToMongo(rows: DataFrame, collection: String, database: String): Unit = {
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

  def writeTransactionsAndAlerts(batch: DataFrame, database: String): Unit = {
    val transactions = batch.withColumn("_id", col("transaction_id"))
      .drop("status")

    val alerts = batch.filter(col("confirmed_alert") === true)
      .withColumn("_id", concat(col("transaction_id"), lit(":blocked_card")))
      .withColumn("alert_type", lit("blocked_card"))
      .select("_id", "transaction_id", "card_id", "alert_type")

    batch.persist()
    try {
      writeToMongo(transactions, TransactionsCollection, database)
      writeToMongo(alerts, AlertsCollection, database)
    } finally {
      batch.unpersist()
    }
  }

  def writeWindows(batch: DataFrame, database: String): Unit = {
    val windows = batch
      .withColumn("window_start", col("window.start"))
      .withColumn("window_end", col("window.end"))
      .withColumn("_id", concat_ws(":", col("card_id"),
        col("window_start").cast("long"), col("window_end").cast("long")))
      .drop("window")

    writeToMongo(windows, WindowsCollection, database)
  }

  def main(args: Array[String]): Unit = {
    val spark = WindowCounts.createSession("MongoDB Results")
    val demo = args.contains("--demo-blocklist")
    val suffix = if (demo) "-demo" else "-100k-10102"

    try {
      val transactions = WindowCounts.readTransactions(spark)

      confirmAlerts(transactions, demo).writeStream
        .outputMode("append")
        .option("checkpointLocation", "checkpoints/transactions" + suffix)
        .foreachBatch { (batch: DataFrame, id: Long) =>
          writeTransactionsAndAlerts(batch, MongoDatabase)
        }
        .start()

      WindowCounts.countPerWindow(transactions).writeStream
        .outputMode("update")
        .option("checkpointLocation", "checkpoints/window-persistence-v2" + suffix)
        .foreachBatch { (batch: DataFrame, id: Long) =>
          writeWindows(batch, MongoDatabase)
        }
        .start()

      spark.streams.awaitAnyTermination()
    } finally {
      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}