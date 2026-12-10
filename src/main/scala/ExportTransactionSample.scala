import org.apache.spark.sql.SparkSession

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.time.{LocalDate, LocalDateTime, LocalTime}
import java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME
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
    val spark = SparkSession
      .builder()
      .appName("CardSignal Kafka Sample")
      .master("local[2]")
      .getOrCreate()

    try {
      val sampleSize = args.headOption.map(_.toInt).getOrElse(100)
      val rows = CloudDataReader.read(spark).take(sampleSize)

      require(
        rows.length == sampleSize,
        s"Expected $sampleSize rows, found ${rows.length}"
      )

      println(s"Read ${rows.length} transactions")

      import spark.implicits._

      val events = rows.toSeq.zipWithIndex.map { case (row, index) =>
        val year = row.getAs[String]("Year").toInt
        val month = row.getAs[String]("Month").toInt
        val day = row.getAs[String]("Day").toInt
        val time = row.getAs[String]("Time")

        val eventTime = f"$year%04d-$month%02d-${day}%02dT$time:00"
        val transactionId = s"b2-sample-${index + 1}"
        val cardId =
          row.getAs[String]("User") + "-" + row.getAs[String]("Card")

        (transactionId, cardId, eventTime)
      }

      val messages =
        events.toDF("transaction_id", "card_id", "event_time").toJSON

      val jsonLines = messages.collect().toList
      val output = Paths.get("data", args.lift(1).getOrElse("transactions_sample.jsonl"))

      Files.write(output, jsonLines.asJava, UTF_8)

      println(s"Saved ${jsonLines.size} messages to $output")
    } finally {
      spark.stop()
    }
  }
}
