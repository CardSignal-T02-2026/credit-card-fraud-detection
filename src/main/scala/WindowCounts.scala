import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

object WindowCounts {

  // Configuration
  val KafkaServer = "localhost:9092"
  val KafkaTopic = "card-transactions"
  val WindowSize = "5 minutes"
  val WatermarkDelay = "10 minutes"
  val ActivityThreshold = 3L
  val CheckpointPath = "checkpoints/t10-console"

  // Create a local Spark session.
  def createSession(name: String): SparkSession = {
    val spark = SparkSession.builder()
      .appName(name)
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  // Read incoming transactions from Kafka.
  def readTransactions(spark: SparkSession): DataFrame = {
    val messages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", KafkaServer)
      .option("subscribe", KafkaTopic)
      .option("startingOffsets", "earliest")
      .load()

    validate(messages)
  }

  // Use the same validation rules as T06.
  // Invalid records must not affect window counts.
  def validate(messages: DataFrame): DataFrame = {
    val schema = new StructType()
      .add("transaction_id", "string")
      .add("card_id", "string")
      .add("event_time", "timestamp")
      .add("_corrupt_record", "string")

    messages
      .select(
        from_json(
          col("value").cast("string"), schema
        ).as("tx")
      )
      .select("tx.*")
      .withColumn(
        "status",
        when(
          col("_corrupt_record").isNotNull,
          "INVALID: malformed record"
        )
        .when(
          expr("coalesce(trim(transaction_id), '') = ''"),
          "INVALID: missing transaction_id"
        )
        .when(
          expr("coalesce(trim(card_id), '') = ''"),
          "INVALID: missing card_id"
        )
        .when(
          col("event_time").isNull,
          "INVALID: missing event_time"
        )
        .otherwise("VALID")
      )
      .drop("_corrupt_record")
      .filter(col("status") === "VALID")
  }

  // Count transactions per card in five-minute windows.
  // The watermark allows late events while limiting old state.
  def countPerWindow(transactions: DataFrame): DataFrame = {
    transactions
      .withWatermark("event_time", WatermarkDelay)
      .groupBy(
        window(col("event_time"), WindowSize),
        col("card_id")
      )
      .count()
      .withColumn(
        "high_activity",
        col("count") >= ActivityThreshold
      )
  }

  // Start the streaming query.
  // Update mode prints windows whenever their counts change.
  def main(args: Array[String]): Unit = {
    val spark = createSession("CardSignal Window Counts")

    try {
      val transactions = readTransactions(spark)
      val windowedCardCounts = countPerWindow(transactions)

      windowedCardCounts.writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("checkpointLocation", CheckpointPath)
        .start()
        .awaitTermination()
    } finally {
      spark.stop()
    }
  }
}