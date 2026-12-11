package spark

object BloomIntegrationTest {
  def main(args: Array[String]): Unit = {
    // =====================================================================
    // 0. Create the Spark session
    // =====================================================================
    val spark = WindowCounts.createSession("Bloom integration test")

    try {
      import spark.implicits._

      // ===================================================================
      // 1. Prepare test cards and run the alert check
      // ===================================================================
      val cards = Seq("0-0", "0-1", "56-0").toDF("card_id")
      val results = WriteResultsToMongo.confirmAlerts(cards, demo = false)

      // ===================================================================
      // 2. Collect results and define the expected outcomes
      // ===================================================================
      val actual = results
        .select("card_id", "bloom_match", "exact_check", "confirmed_alert")
        .as[(String, Boolean, String, Boolean)]
        .collect()
        .toSet

      val expected = Set(
        // The exact check confirms that this card is on the blocklist.
        ("0-0", true, "BLOCKED", true),

        // Bloom finds no match, so the exact check is skipped.
        ("0-1", false, "SKIPPED", false),

        // Bloom false positive: the exact check finds no blocklist entry.
        ("56-0", true, "UNLISTED", false)
      )

      // ===================================================================
      // 3. Print the results and verify all three cases
      // ===================================================================
      actual.toList.sortBy(_._1).foreach(println)
      require(actual == expected, s"Expected $expected but got $actual")
      println("PASS: Spark verified all 3 cards using the packaged blocklist")
    } finally {
      spark.stop()
    }
  }
}