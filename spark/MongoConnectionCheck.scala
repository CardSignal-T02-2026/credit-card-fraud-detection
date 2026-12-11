package spark

import org.apache.spark.sql.SparkSession

object MongoConnectionCheck {
  def main(args: Array[String]): Unit = {
    // =====================================================================
    // 0. Create the Spark session
    // =====================================================================
    val spark = SparkSession.builder()
      .appName("CardSignal MongoDB Check")
      .master("local[2]")
      .getOrCreate()

    try {
      // ===================================================================
      // 1. Configure the local MongoDB connection
      // ===================================================================
      val mongo = Map(
        "connection.uri" -> "mongodb://localhost:27017",
        "database"       -> "cardsignal_test",
        "collection"     -> "transactions"
      )

      // ===================================================================
      // 2. Create and write a sample transaction
      // ===================================================================
      val transaction = spark.sql("""
        SELECT
          'sample-v1-row-1' AS _id,
          '0-0' AS card_id,
          CAST(134.09 AS DECIMAL(12, 2)) AS amount,
          '3527213246127876953' AS merchant,
          false AS fraud_label
      """)

      transaction.write
        .format("mongodb")
        .options(mongo)
        .mode("append")
        .save()

      // ===================================================================
      // 3. Read the sample transaction back by ID
      // ===================================================================
      spark.read
        .format("mongodb")
        .options(mongo)
        .schema(transaction.schema)
        .load()
        .where("_id = 'sample-v1-row-1'")
        .select("_id", "amount", "fraud_label")
        .show(false)
    } finally {
      spark.stop()
    }
  }
}