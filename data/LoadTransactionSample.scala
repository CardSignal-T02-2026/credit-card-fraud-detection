// import org.apache.spark.sql.SparkSession
// import org.apache.spark.sql.functions._

// object LoadTransactionSample {
//   def main(args: Array[String]): Unit = {
//     val spark = SparkSession.builder()
//       .appName("CardSignal Transaction Sample")
//       .master("local[2]")
//       .getOrCreate()

//     try {
//       import spark.implicits._

//       val rows = CloudDataReader.read(spark).take(5)
//       require(rows.length == 5, s"Expected 100 rows, found ${rows.length}")

//       val transactions = rows.toSeq.zipWithIndex.map { case (row, index) =>
//           def field(name: String): String = row.getAs[String](name)

//           (
//             s"b2-sample-${index + 1}",
//             s"${field("User")}-${field("Card")}",
//             field("Amount"),
//             field("Merchant Name"),
//             field("Is Fraud?")
//           )
//         }.toDF("_id", "card_id", "raw_amount", "merchant", "raw_fraud")
//         .withColumn("amount",
//           regexp_replace(col("raw_amount"), "[$,]", "").cast("decimal(18,2)"))
//         .withColumn("fraud_label",
//           when(lower(trim(col("raw_fraud"))) === "yes", true)
//             .when(lower(trim(col("raw_fraud"))) === "no", false))
//         .drop("raw_amount", "raw_fraud")

//       transactions.write
//         .format("mongodb")
//         .option("connection.uri", "mongodb://localhost:27017")
//         .option("database", "cardsignal_test")
//         .option("collection", "transactions_sample")
//         .option("operationType", "replace")
//         .option("upsertDocument", "true")
//         .mode("append")
//         .save()

//       println(s"Saved ${rows.length} transactions to cardsignal_test.transactions_sample")
//     } finally {
//       spark.stop()
//     }
//   }
// }