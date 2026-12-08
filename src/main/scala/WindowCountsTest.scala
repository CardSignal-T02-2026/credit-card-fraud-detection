import java.nio.file.{Files, Path}
import java.nio.charset.StandardCharsets

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

import scala.collection.mutable

object WindowCountsTest {

  // Test configuration
  val TestDate = "2026-01-01"
  val TestCard = "0-0"

  type WindowKey = (String, String)

  // Create a small JSON transaction for testing.
  def transaction(
      id: String,
      card: String,
      time: String
  ): String = {
    s"""{"transaction_id":"$id","card_id":"$card","event_time":"${TestDate}T$time"}"""
  }

  // Publish one file as a separate streaming batch.
  def publishBatch(
      directory: Path,
      batchNumber: Int,
      events: Seq[String]
  ): Unit = {

    println(s"\n--- INPUT BATCH $batchNumber ---")
    events.foreach(println)

    val content = events.mkString("\n") + "\n"

    val temporaryFile = Files.createTempFile(
      directory.getParent,
      "batch-",
      ".tmp"
    )

    Files.write(
      temporaryFile,
      content.getBytes(StandardCharsets.UTF_8)
    )

    Files.move(
      temporaryFile,
      directory.resolve(s"batch-$batchNumber.jsonl")
    )
  }

  // Compare expected and actual window counts.
  def check(
      step: String,
      expected: Map[WindowKey, Long],
      actual: Map[WindowKey, Long]
  ): Unit = {

    println(s"\n--- $step ---")
    println(s"Expected: $expected")
    println(s"Actual:   $actual")

    if (expected == actual) {
      println(s"PASS: $step")
    } else {
      println(s"FAIL: $step")
      throw new AssertionError(step)
    }
  }

  // Test normal events, accepted late events,
  // watermark advancement and rejected late events.
  def main(args: Array[String]): Unit = {

    val spark = WindowCounts.createSession(
      "CardSignal Window Test"
    )

    val testRoot = Files.createTempDirectory(
      "cardsignal-t10-"
    )

    val inputDirectory = Files.createDirectory(
      testRoot.resolve("input")
    )

    val checkpoint = testRoot.resolve("checkpoint")

    val latestCounts =
      mutable.Map.empty[WindowKey, Long]

    val activityFlags =
      mutable.Map.empty[WindowKey, Boolean]

    try {
      val messages = spark.readStream
        .format("text")
        .option("maxFilesPerTrigger", 1)
        .load(inputDirectory.toUri.toString)

      val transactions =
        WindowCounts.validate(messages)

      val windowedCardCounts =
        WindowCounts.countPerWindow(transactions)

      // Update mode emits only changed windows.
      // Keep their latest values for our assertions.
      val query = windowedCardCounts.writeStream
        .outputMode("update")
        .option(
          "checkpointLocation",
          checkpoint.toUri.toString
        )
        .foreachBatch {
          (batch: DataFrame, batchId: Long) =>

            val rows = batch.select(
              col("card_id"),
              date_format(
                col("window.start"),
                "HH:mm"
              ).as("window_start"),
              col("count"),
              col("high_activity")
            ).collect()

            latestCounts.synchronized {
              rows.foreach { row =>
                val key = (
                  row.getAs[String]("card_id"),
                  row.getAs[String]("window_start")
                )

                latestCounts(key) =
                  row.getAs[Long]("count")

                activityFlags(key) =
                  row.getAs[Boolean]("high_activity")
              }
            }
        }
        .start()

      try {

        // STEP 1: Normal events in two windows.
        publishBatch(
          inputDirectory,
          1,
          Seq(
            transaction("test-1", TestCard, "12:01:00"),
            transaction("test-2", TestCard, "12:03:00"),
            transaction("test-3", TestCard, "12:06:00"),
            transaction("test-4", "other", "12:07:00")
          )
        )

        query.processAllAvailable()

        val expected1 = Map(
          (TestCard, "12:00") -> 2L,
          (TestCard, "12:05") -> 1L,
          ("other", "12:05") -> 1L
        )

        check(
          "Two windows",
          expected1,
          latestCounts.synchronized {
            latestCounts.toMap
          }
        )

        assert(!activityFlags.synchronized {
          activityFlags((TestCard, "12:00"))
        })

        // STEP 2: Late event, but still accepted.
        publishBatch(
          inputDirectory,
          2,
          Seq(
            transaction("test-5", TestCard, "12:02:00")
          )
        )

        query.processAllAvailable()

        val expected2 = expected1.updated(
          (TestCard, "12:00"), 3L
        )

        check(
          "Accepted late event",
          expected2,
          latestCounts.synchronized {
            latestCounts.toMap
          }
        )

        assert(activityFlags.synchronized {
          activityFlags((TestCard, "12:00"))
        })

        println("PASS: High activity detected")

        // STEP 3: Move event time forward.
        publishBatch(
          inputDirectory,
          3,
          Seq(
            transaction("test-6", TestCard, "12:30:00")
          )
        )

        query.processAllAvailable()

        val expected3 = expected2.updated(
          (TestCard, "12:30"), 1L
        )

        check(
          "Watermark advancement",
          expected3,
          latestCounts.synchronized {
            latestCounts.toMap
          }
        )

        val previousBatchId =
          query.recentProgress.map(_.batchId).max

        // STEP 4: Very late event must be dropped.
        publishBatch(
          inputDirectory,
          4,
          Seq(
            transaction("test-7", TestCard, "12:04:00")
          )
        )

        query.processAllAvailable()

        check(
          "Very late event rejected",
          expected3,
          latestCounts.synchronized {
            latestCounts.toMap
          }
        )

        val droppedRows = query.recentProgress
          .filter(_.batchId > previousBatchId)
          .flatMap(_.stateOperators)
          .map(_.numRowsDroppedByWatermark)
          .sum

        println(
          s"Rows dropped by watermark: $droppedRows"
        )

        assert(
          droppedRows == 1L,
          "Expected one event to be dropped"
        )

        println("\n==============================")
        println("PASS: ALL T10 TESTS PASSED")
        println("==============================")

      } finally {
        query.stop()
      }

    } finally {
      spark.stop()
    }
  }
}