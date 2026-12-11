package spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

object ReadKafkaTransactions {
  def main(args: Array[String]): Unit = {
    // =====================================================================
    // 0. Create the Spark session and interpret event timestamps in UTC
    // =====================================================================
    val spark = SparkSession.builder()
      .appName("Read Kafka Transactions")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // =====================================================================
    // 1. Define the expected transaction fields
    // =====================================================================
    val schema = new StructType()
      .add("transaction_id", "string")
      .add("card_id", "string")
      .add("event_time", "timestamp")
      .add("_corrupt_record", "string")

    // =====================================================================
    // 2. Read from the earliest available offset in the Kafka topic
    // =====================================================================
    val messages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "card-transactions")
      .option("startingOffsets", "earliest")
      .load()

    // =====================================================================
    // 3. Parse each message and report the first validation failure
    // =====================================================================
    val transactions = messages
      .select(from_json(col("value").cast("string"), schema).as("tx"))
      .select("tx.*")
      .withColumn("status",
        when(col("_corrupt_record").isNotNull, "INVALID: malformed record")
          .when(expr("coalesce(trim(transaction_id), '') = ''"), "INVALID: missing transaction_id")
          .when(expr("coalesce(trim(card_id), '') = ''"), "INVALID: missing card_id")
          .when(col("event_time").isNull, "INVALID: missing event_time")
          .otherwise("VALID")
      )
      .drop("_corrupt_record")

    // =====================================================================
    // 4. Display both valid and invalid transactions in the console
    // =====================================================================
    transactions.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .start()
      .awaitTermination()
  }
}