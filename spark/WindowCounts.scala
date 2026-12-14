package spark


import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

object WindowCounts {
  val WindowSize = "5 minutes"
  val WatermarkDelay = "10 minutes"
  val ActivityThreshold = 3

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

  def readTransactions(spark: SparkSession): DataFrame = {
    val messages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "card-transactions")
      .option("startingOffsets", "earliest")
      .load()

    validate(messages)
  }

  def validate(messages: DataFrame): DataFrame = {
    val schema = new StructType()
      .add("transaction_id", "string")
      .add("card_id", "string")
      .add("event_time", "timestamp")
      .add("_corrupt_record", "string")

    messages
      .select(from_json(col("value").cast("string"), schema).as("tx"))
      .select("tx.*")
      .filter(col("_corrupt_record").isNull)
      .filter(expr("coalesce(trim(transaction_id), '') != ''"))
      .filter(expr("coalesce(trim(card_id), '') != ''"))
      .filter(col("event_time").isNotNull)
      .drop("_corrupt_record")
      .withColumn("status", lit("VALID"))
  }

  def countPerWindow(transactions: DataFrame): DataFrame = {
    transactions
      .withWatermark("event_time", WatermarkDelay)
      .groupBy(window(col("event_time"), WindowSize), col("card_id"))
      // Count each transaction ID once per card and five-minute window.
      .agg(size(collect_set(col("transaction_id"))).cast("long").as("count"))
      .withColumn("high_activity", col("count") >= ActivityThreshold)
  }

  def main(args: Array[String]): Unit = {
    val spark = createSession("Window Counts")

    countPerWindow(readTransactions(spark)).writeStream
      .format("console")
      .outputMode("update")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/window-counts-v2")
      .start()
      .awaitTermination()
  }
}