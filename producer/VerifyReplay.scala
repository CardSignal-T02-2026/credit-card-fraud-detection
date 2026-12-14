package producer

import spark.WindowCounts

import java.nio.file.{Files, Paths}

object VerifyReplay {

  def main(args: Array[String]): Unit = {

    // =====================================================================
    // 0. Replay settings and Spark session
    // =====================================================================
    val topic = "card-transactions"

    // Use the offsets measured before and after publishing to partition 0.
    require(
      args.length == 3,
      "Usage: runMain producer.VerifyReplay <startInclusive> <endExclusive> <expectedRecords>"
    )

    val start = args(0).toLong
    val end = args(1).toLong
    val expectedRecords = args(2).toLong

    require(start >= 0 && end > start, "Expected 0 <= start < end")
    require(expectedRecords > 0, "Expected record count must be positive")

    val spark = WindowCounts.createSession("Verify transaction replay")

    try {
      import spark.implicits._

      // ===================================================================
      // 1. Read the replay from Kafka
      // ===================================================================
      val messages = spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("assign", s"""{"$topic":[0]}""")
        .option("startingOffsets", s"""{"$topic":{"0":$start}}""")
        .option("endingOffsets", s"""{"$topic":{"0":$end}}""")
        .load()
        .selectExpr("CAST(value AS STRING) AS value")
        .cache()

      // ===================================================================
      // 2. Check the record count and validate transactions
      // ===================================================================
      val total = messages.count()

      require(
        total == expectedRecords,
        s"Expected $expectedRecords Kafka records in the replay, read $total"
      )

      // The MongoDB writer uses this validator.
      // An empty transaction must be rejected.
      val emptyTransaction = Seq("{}").toDF("value")

      require(
        WindowCounts.validate(emptyTransaction).take(1).isEmpty,
        "The validator accepted an empty transaction."
      )

      val accepted = WindowCounts.validate(messages).count()
      val rejected = total - accepted

      // ===================================================================
      // 3. Save the validation summary
      // ===================================================================
      val summary = Seq(
        s"Kafka topic: $topic, partition: 0, offsets: [$start, $end)",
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