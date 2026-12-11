package spark


import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

object ReadKafkaTransactions {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Read Kafka Transactions")
      .master("local[2]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val schema = new StructType()
      .add("transaction_id", "string")
      .add("card_id", "string")
      .add("event_time", "timestamp")
      .add("_corrupt_record", "string")

    val messages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "card-transactions")
      .option("startingOffsets", "earliest")
      .load()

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

    transactions.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .start()
      .awaitTermination()
  }
}