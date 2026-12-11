package spark

object BloomIntegrationTest {
  def main(args: Array[String]): Unit = {
    val spark = WindowCounts.createSession("Bloom integration test")

    try {
      import spark.implicits._

      val cards = Seq("0-0", "0-1", "56-0").toDF("card_id")
      val results = WriteResultsToMongo.confirmAlerts(cards, demo = false)

      val actual = results
        .select("card_id", "bloom_match", "exact_check", "confirmed_alert")
        .as[(String, Boolean, String, Boolean)]
        .collect()
        .toSet

      val expected = Set(
        ("0-0", true, "BLOCKED", true),
        ("0-1", false, "SKIPPED", false),
        ("56-0", true, "UNLISTED", false)
      )

      actual.toList.sortBy(_._1).foreach(println)
      require(actual == expected, s"Expected $expected but got $actual")
      println("PASS: Spark verified all 3 cards using the packaged blocklist")
    } finally {
      spark.stop()
    }
  }
}