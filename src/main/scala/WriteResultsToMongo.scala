import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WriteResultsToMongo {
  val MongoUri = "mongodb://localhost:27017"
  val MongoDatabase = "cardsignal_test"

  val TransactionsCollection = "transactions"
  val AlertsCollection = "alerts"
  val WindowsCollection = "window_counts"

  // Temporary blocklist until the Bloom filter is integrated.
  def confirmAlerts(transactions: DataFrame, demo: Boolean): DataFrame = {
    val confirmed = if (demo) col("card_id") === "0-0" else lit(false)
    transactions.withColumn("confirmed_alert", confirmed)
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

    writeToMongo(transactions, TransactionsCollection, database)
    writeToMongo(alerts, AlertsCollection, database)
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
    val transactions = WindowCounts.readTransactions(spark)
    val suffix = if (demo) "-demo" else ""

    confirmAlerts(transactions, demo).writeStream
      .outputMode("append")
      .option("checkpointLocation", "checkpoints/transactions" + suffix)
      .foreachBatch { (batch: DataFrame, id: Long) =>
        writeTransactionsAndAlerts(batch, MongoDatabase)
      }
      .start()

    WindowCounts.countPerWindow(transactions).writeStream
      .outputMode("update")
      .option("checkpointLocation", "checkpoints/window-persistence" + suffix)
      .foreachBatch { (batch: DataFrame, id: Long) =>
        writeWindows(batch, MongoDatabase)
      }
      .start()

    try spark.streams.awaitAnyTermination()
    finally {
      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}