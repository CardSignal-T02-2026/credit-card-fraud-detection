import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import java.util.UUID

object MongoWriteTest {

  import WriteResultsToMongo._

  // Use an isolated database for every test run.
  // This protects existing project data.
  val TestDatabase =
    "cardsignal_t11_test_" +
      UUID.randomUUID().toString.replace("-", "")

  // Read documents back using the existing MongoDB connector.
  def readCollection(
      spark: SparkSession,
      collection: String
  ): DataFrame = {

    spark.read
      .format("mongodb")
      .option("connection.uri", MongoUri)
      .option("database", TestDatabase)
      .option("collection", collection)
      .load()
  }

  // Print and verify expected values.
  def check[A](
      name: String,
      expected: A,
      actual: A
  ): Unit = {

    println(s"\n--- $name ---")
    println(s"Expected: $expected")
    println(s"Actual:   $actual")

    if (expected == actual) {
      println(s"PASS: $name")
    } else {
      println(s"FAIL: $name")
      throw new AssertionError(name)
    }
  }

  // Count documents in all three collections.
  def documentCounts(
      spark: SparkSession
  ): (Long, Long, Long) = {

    (
      readCollection(spark, TransactionsCollection).count(),
      readCollection(spark, AlertsCollection).count(),
      readCollection(spark, WindowsCollection).count()
    )
  }

  // Verify the stored value of the first five-minute window.
  def verifyWindow(
      spark: SparkSession,
      expectedCount: Long,
      expectedActivity: Boolean
  ): Unit = {

    val window = readCollection(spark, WindowsCollection)
      .filter(
        col("card_id") === "0-0" &&
        col("window_start") ===
          lit("2026-01-01 12:00:00").cast("timestamp")
      )
      .select("count", "high_activity")
      .collect()

    check("Unique window document", 1, window.length)

    check(
      "Window transaction count",
      expectedCount,
      window.head.getAs[Long]("count")
    )

    check(
      "Window high activity flag",
      expectedActivity,
      window.head.getAs[Boolean]("high_activity")
    )
  }

  // Verify actual database writes and repeated batch behavior.
  def main(args: Array[String]): Unit = {

    val spark = WindowCounts.createSession(
      "CardSignal MongoDB Write Test"
    )

    import spark.implicits._

    try {

      println(s"Test database: $TestDatabase")

      // STEP 1: Four normal transactions.
      val input = Seq(
        WindowCountsTest.transaction(
          "test-1", "0-0", "12:01:00"
        ),
        WindowCountsTest.transaction(
          "test-2", "0-0", "12:03:00"
        ),
        WindowCountsTest.transaction(
          "test-3", "0-0", "12:06:00"
        ),
        WindowCountsTest.transaction(
          "test-4", "other", "12:07:00"
        )
      ).toDF("value")

      println("\n--- INPUT BATCH 1 ---")
      input.show(false)

      val transactions = WindowCounts.validate(input)

      // Use the temporary T09 demonstration blocklist.
      val confirmed = confirmAlerts(
        transactions,
        demo = false
      )

      val windows =
        WindowCounts.countPerWindow(transactions)

      writeTransactionsAndAlerts(
        confirmed,
        TestDatabase
      )

      writeWindows(windows, TestDatabase)

      val initialCounts = documentCounts(spark)

      check(
        "Initial document counts",
        (4L, 3L, 3L),
        initialCounts
      )

      verifyWindow(spark, 2L, false)

      // STEP 2: Verify a known transaction.
      val knownTransaction =
        readCollection(spark, TransactionsCollection)
          .filter(col("_id") === "test-1")

      knownTransaction.show(false)

      check(
        "Known transaction exists",
        1L,
        knownTransaction.count()
      )

      check(
        "Correct transaction card",
        "0-0",
        knownTransaction.first().getAs[String]("card_id")
      )

      // STEP 3: Verify a confirmed blocked-card alert.
      val confirmedAlert =
        readCollection(spark, AlertsCollection)
          .filter(col("_id") === "test-1:blocked_card")

      confirmedAlert.show(false)

      check(
        "Confirmed alert exists",
        1L,
        confirmedAlert.count()
      )

      check(
        "Correct alert type",
        "blocked_card",
        confirmedAlert.first().getAs[String]("alert_type")
      )

      // Unblocked transactions must not generate alerts.
      val unexpectedAlerts =
        readCollection(spark, AlertsCollection)
          .filter(col("transaction_id") === "test-4")
          .count()

      check(
        "Unblocked card produces no alert",
        0L,
        unexpectedAlerts
      )

      // STEP 4: Write the exact same batch again.
      println("\n--- REPEATING BATCH 1 ---")

      writeTransactionsAndAlerts(
        confirmed,
        TestDatabase
      )

      writeWindows(windows, TestDatabase)

      check(
        "Repeated batch creates no duplicates",
        initialCounts,
        documentCounts(spark)
      )

      verifyWindow(spark, 2L, false)

      // STEP 5: Simulate an accepted late transaction.
      val lateInput = Seq(
        WindowCountsTest.transaction(
          "test-5", "0-0", "12:02:00"
        )
      ).toDF("value")

      println("\n--- INPUT BATCH 2: LATE EVENT ---")
      lateInput.show(false)

      val lateTransaction =
        WindowCounts.validate(lateInput)

      val confirmedLateTransaction =
        confirmAlerts(lateTransaction, demo = false)

      // Reconstruct the expected cumulative window result.
      // Actual streaming lateness was tested in T10.
      val updatedWindows = WindowCounts.countPerWindow(
        transactions.unionByName(lateTransaction)
      )

      writeTransactionsAndAlerts(
        confirmedLateTransaction,
        TestDatabase
      )

      writeWindows(updatedWindows, TestDatabase)

      val updatedCounts = documentCounts(spark)

      check(
        "Updated document counts",
        (5L, 4L, 3L),
        updatedCounts
      )

      verifyWindow(spark, 3L, true)

      // STEP 6: Repeat the updated batch.
      println("\n--- REPEATING BATCH 2 ---")

      writeTransactionsAndAlerts(
        confirmedLateTransaction,
        TestDatabase
      )

      writeWindows(updatedWindows, TestDatabase)

      check(
        "Repeated updated batch creates no duplicates",
        updatedCounts,
        documentCounts(spark)
      )

      verifyWindow(spark, 3L, true)

      // Final database evidence.
      println("\n--- TRANSACTIONS ---")
      readCollection(spark, TransactionsCollection)
        .show(false)

      println("\n--- ALERTS ---")
      readCollection(spark, AlertsCollection)
        .show(false)

      println("\n--- WINDOW COUNTS ---")
      readCollection(spark, WindowsCollection)
        .show(false)

      println("\n================================")
      println("PASS: ALL T11 MONGODB TESTS PASSED")
      println(s"Database: $TestDatabase")
      println("================================")

    } finally {
      spark.stop()
    }
  }
}