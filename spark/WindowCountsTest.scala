package spark


import java.nio.file.Files
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WindowCountsTest {

  def transaction(id: String, card: String, time: String): String = {
    s"""{"transaction_id":"$id","card_id":"$card","event_time":"2026-01-01T$time"}"""
  }

  def main(args: Array[String]): Unit = {
    val spark = WindowCounts.createSession("Window Counts Test")

    val root = Files.createTempDirectory("cardsignal-test")
    val input = Files.createDirectory(root.resolve("input"))

    val messages = spark.readStream.text(input.toUri.toString)
    val transactions = WindowCounts.validate(messages)
    val windows = WindowCounts.countPerWindow(transactions)

    var results = Map.empty[(String, String), (Long, Boolean)]

    val query = windows.writeStream
      .outputMode("update")
      .option("checkpointLocation", root.resolve("checkpoint").toUri.toString)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        val rows = batch.select(
          col("card_id"),
          date_format(col("window.start"), "HH:mm"),
          col("count"),
          col("high_activity")
        ).collect()

        rows.foreach { row =>
          val key = (row.getString(0), row.getString(1))
          results = results.updated(key, (row.getLong(2), row.getBoolean(3)))
        }
      }
      .start()

    // Send one batch and wait until Spark finishes processing it.
    def sendBatch(number: Int, events: String*): Unit = {
      println(s"\nInput batch $number:")
      events.foreach(println)

      val file = root.resolve(s"batch-$number.json")
      Files.writeString(file, events.mkString("\n") + "\n")
      Files.move(file, input.resolve(file.getFileName))
      query.processAllAvailable()
    }

    def check(name: String, expected: Map[(String, String), (Long, Boolean)]): Unit = {
      println(s"\n$name")
      println(s"Expected: $expected")
      println(s"Actual:   $results")
      assert(results == expected, s"FAIL: $name")
      println(s"PASS: $name")
    }

    try {
      // Normal transactions in two windows.
      sendBatch(1,
        transaction("test-1", "0-0", "12:01:00"),
        transaction("test-2", "0-0", "12:03:00"),
        transaction("test-3", "0-0", "12:06:00"),
        transaction("test-4", "other", "12:07:00")
      )

      val expected1 = Map(
        ("0-0", "12:00") -> (2L, false),
        ("0-0", "12:05") -> (1L, false),
        ("other", "12:05") -> (1L, false)
      )
      check("Two windows", expected1)

      // Replaying an earlier transaction must not trigger high activity.
      sendBatch(2, transaction("test-1", "0-0", "12:01:00"))
      check("Duplicate across batches ignored", expected1)

      // Two copies of one new late transaction should raise the count only once.
      val late = transaction("test-5", "0-0", "12:02:00")
      sendBatch(3, late, late)

      val expected2 = expected1.updated(("0-0", "12:00"), (3L, true))
      check("Duplicate within a batch ignored and high activity detected", expected2)

      // Advance the watermark to 12:20.
      sendBatch(4, transaction("test-6", "0-0", "12:30:00"))

      val expected3 = expected2.updated(("0-0", "12:30"), (1L, false))
      check("Watermark advancement", expected3)

      val previousBatch = query.recentProgress.map(_.batchId).max

      // Very late transaction rejected.
      sendBatch(5, transaction("test-7", "0-0", "12:04:00"))
      check("Very late event rejected", expected3)

      val dropped = query.recentProgress
        .filter(_.batchId > previousBatch)
        .flatMap(_.stateOperators)
        .map(_.numRowsDroppedByWatermark)
        .sum

      println(s"Rows dropped by watermark: $dropped")
      assert(dropped == 1)

      println("\nPASS: ALL WINDOW COUNT TESTS PASSED")
    } finally {
      query.stop()
      spark.stop()
    }
  }
}