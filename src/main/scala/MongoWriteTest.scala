import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object MongoWriteTest {
  import WriteResultsToMongo._

val TestDatabase = "cardsignal_mongo_test_" + System.currentTimeMillis()

  def main(args: Array[String]): Unit = {
    val spark = WindowCounts.createSession("MongoDB Write Test")
    import spark.implicits._

    // Read a MongoDB collection.
    def read(collection: String): DataFrame = {
      spark.read.format("mongodb")
        .option("connection.uri", MongoUri)
        .option("database", TestDatabase)
        .option("collection", collection)
        .load()
    }

    // Compare expected and actual results.
    def check[A](name: String, expected: A, actual: A): Unit = {
      println(s"\n$name")
      println(s"Expected: $expected")
      println(s"Actual:   $actual")
      assert(expected == actual, s"FAIL: $name")
      println(s"PASS: $name")
    }

    def counts(): (Long, Long, Long) = {
      (read(TransactionsCollection).count(),
       read(AlertsCollection).count(),
       read(WindowsCollection).count())
    }

    def checkWindow(expectedCount: Long, expectedActivity: Boolean): Unit = {
      val rows = read(WindowsCollection)
        .filter(col("_id") === "0-0:1767268800:1767269100")
        .select("count", "high_activity")
        .collect()

      check("Unique window", 1, rows.length)
      check("Window count", expectedCount, rows.head.getLong(0))
      check("High activity", expectedActivity, rows.head.getBoolean(1))
    }

    try {
      println(s"Test database: $TestDatabase")

      val input = Seq(
        WindowCountsTest.transaction("test-1", "0-0", "12:01:00"),
        WindowCountsTest.transaction("test-2", "0-0", "12:03:00"),
        WindowCountsTest.transaction("test-3", "0-0", "12:06:00"),
        WindowCountsTest.transaction("test-4", "other", "12:07:00")
      ).toDF("value")

      println("Input batch 1:")
      input.show(false)

      val transactions = WindowCounts.validate(input)

      // Use the real blocklist after Bloom filter integration.
      val confirmed = confirmAlerts(transactions, demo = true)
      val windows = WindowCounts.countPerWindow(transactions)

      writeTransactionsAndAlerts(confirmed, TestDatabase)
      writeWindows(windows, TestDatabase)

      check("Initial document counts", (4L, 3L, 3L), counts())
      checkWindow(2L, false)

      val known = read(TransactionsCollection).filter(col("_id") === "test-1")
      check("Known transaction exists", 1L, known.count())
      check("Correct card", "0-0", known.first().getAs[String]("card_id"))

      val alerts = read(AlertsCollection)
      val alert = alerts.filter(col("_id") === "test-1:blocked_card")

      check("Confirmed alert exists", 1L, alert.count())
      check("Alert type", "blocked_card", alert.first().getAs[String]("alert_type"))
      check("Unblocked card has no alert", 0L,
        alerts.filter(col("transaction_id") === "test-4").count())

      // Repeat the same batch to check duplicate prevention.
      writeTransactionsAndAlerts(confirmed, TestDatabase)
      writeWindows(windows, TestDatabase)

      check("No duplicate documents", (4L, 3L, 3L), counts())
      checkWindow(2L, false)

      // Add a late transaction.
      val lateInput = Seq(
        WindowCountsTest.transaction("test-5", "0-0", "12:02:00")
      ).toDF("value")

      println("Input batch 2:")
      lateInput.show(false)

      val late = WindowCounts.validate(lateInput)

     // Use the real blocklist after Bloom filter integration.
      val confirmedLate = confirmAlerts(late, demo = true)
      val updatedWindows = WindowCounts.countPerWindow(transactions.unionByName(late))

      writeTransactionsAndAlerts(confirmedLate, TestDatabase)
      writeWindows(updatedWindows, TestDatabase)

      check("Updated document counts", (5L, 4L, 3L), counts())
      checkWindow(3L, true)

      // Repeat the updated batch.
      writeTransactionsAndAlerts(confirmedLate, TestDatabase)
      writeWindows(updatedWindows, TestDatabase)

      check("No duplicates after update", (5L, 4L, 3L), counts())
      checkWindow(3L, true)

      println("\nTransactions:")
      read(TransactionsCollection).show(false)

      println("\nAlerts:")
      read(AlertsCollection).show(false)

      println("\nWindow counts:")
      read(WindowsCollection).show(false)

     println("PASS: ALL MONGODB PERSISTENCE TESTS PASSED")
      println(s"Database: $TestDatabase")
    } finally {
      spark.stop()
    }
  }
}