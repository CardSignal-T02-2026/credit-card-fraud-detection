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

  // Check each card with the Bloom filter and verify possible matches against the exact blocklist.
  def confirmAlerts(transactions: DataFrame, demo: Boolean): DataFrame = {
    val blockedCards = if (demo) {
      Set(DemoBlockedCard)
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
        col("bloom_match"),
        col("exact_check"),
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
        "\"T09 blocked-card checks enabled.\""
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