package producer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.rand
import data.CloudDataReader


import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

case class TransactionEvent(
    transaction_id: String,
    card_id: String,
    event_time: String,
    amount: BigDecimal,
    merchant: String,
    fraud_label: Boolean
)

object ExportTransactionSample {

  def main(args: Array[String]): Unit = {

    // =====================================================================
    // 0. Settings and SparkSession
    // =====================================================================
    val sampleSize = args.headOption.map(_.toInt).getOrElse(100000)
    val outputName = args.lift(1).getOrElse(s"transactions_random_$sampleSize.jsonl")
    val sampleSeed = args.lift(2).map(_.toLong).getOrElse(42L)

    require(sampleSize > 0, "Sample size must be positive")

    val spark = SparkSession
      .builder()
      .appName("CardSignal Random Kafka Sample")
      .master("local[2]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      import spark.implicits._

      // ===================================================================
      // 1. Select random rows from the source CSV
      // ===================================================================
      val rows = CloudDataReader.read(spark)
        .select("User", "Card", "Year", "Month", "Day", "Time")
        .orderBy(rand(sampleSeed))
        .take(sampleSize)

      require(
        rows.length == sampleSize,
        s"Expected $sampleSize rows, found ${rows.length}"
      )

      // ===================================================================
      // 2. Convert the sampled rows to Kafka events
      // ===================================================================
      val events = rows.toSeq.zipWithIndex.map { case (row, index) =>
        val year = row.getAs[String]("Year").toInt
        val month = row.getAs[String]("Month").toInt
        val day = row.getAs[String]("Day").toInt
        val time = row.getAs[String]("Time")

        val eventTime = f"$year%04d-$month%02d-${day}%02dT$time:00"
        val transactionId = s"b2-random-$sampleSeed-$sampleSize-${index + 1}"
        val cardId = row.getAs[String]("User") + "-" + row.getAs[String]("Card")

        (transactionId, cardId, eventTime)
      }

      // ===================================================================
      // 3. Sort by event time and write the JSONL file
      // ===================================================================
      val jsonLines = events
        .toDF("transaction_id", "card_id", "event_time")
        .orderBy("event_time", "transaction_id")
        .toJSON
        .collect()
        .toList

      val output = Paths.get("data", outputName)
      Files.write(output, jsonLines.asJava, UTF_8)

      println(s"Saved ${jsonLines.size} randomly selected transactions to $output")
    } finally {
      spark.stop()
    }
  }
}