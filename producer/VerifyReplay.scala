package producer

import spark.WindowCounts
import java.nio.file.{Files, Paths}

object VerifyReplay {
  def main(args: Array[String]): Unit = {
    // Partition 0 offsets recorded immediately before and after this replay.
    val start = 102L
    val end = 10102L
    val spark = WindowCounts.createSession("Verify transaction replay")

    try {
      val messages = spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("assign", """{"card-transactions":[0]}""")
        .option("startingOffsets", s"""{"card-transactions":{"0":$start}}""")
        .option("endingOffsets", s"""{"card-transactions":{"0":$end}}""")
        .load()
        .selectExpr("CAST(value AS STRING) AS value")
        .cache()

      val total = messages.count()
      require(total == 10000L, s"Expected 10000 Kafka records in the replay, read $total")

      // Check that the same validator used by the writer excludes invalid rows.
      import spark.implicits._
      require(WindowCounts.validate(Seq("{}").toDF("value")).take(1).isEmpty,
        "The validator returned a row for an empty transaction. Check its filtering rules.")
      val accepted = WindowCounts.validate(messages).count()
      val rejected = total - accepted
      val summary = Seq(
        s"Kafka topic: card-transactions, partition: 0, offsets: [$start, $end)",
        s"Kafka records read: $total",
        s"Accepted by transaction validation: $accepted",
        s"Rejected by transaction validation: $rejected"
      ).mkString("\n")

      val output = Paths.get(s"replay-validation-$start-$end.txt")
      Files.writeString(output, summary + "\n")
      println(summary)
      println(s"Saved: ${output.toAbsolutePath}")
    } finally {
      spark.stop()
    }
  }
}