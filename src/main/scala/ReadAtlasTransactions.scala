import io.github.cdimascio.dotenv.Dotenv
import org.apache.spark.sql.SparkSession

/**
 * Reads stored transactions from MongoDB Atlas and previews their schema.
 */
object ReadAtlasTransactions {

  def main(args: Array[String]): Unit = {

    // =====================================================================
    // 0. SparkSession
    // =====================================================================
    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("CardSignal transaction analytics")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      // ===================================================================
      // 1. Reading MongoDB Atlas
      // ===================================================================
      val env = Dotenv.configure()
         .directory("./data")
         .load()
      val mongoUri = env.get("MONGODB_URI")
      val database = env.get("MONGODB_DATABASE")

      require(Option(mongoUri).exists(_.trim.nonEmpty), "Set MONGODB_URI in .env")
      require(Option(database).exists(_.trim.nonEmpty), "Set MONGODB_DATABASE in .env")

      val transactions = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", database)
        .option("collection", "transactions")
        .load()

      transactions.printSchema()
      transactions.show(3, truncate = false)
    } finally {
      spark.stop()
    }
  }
}