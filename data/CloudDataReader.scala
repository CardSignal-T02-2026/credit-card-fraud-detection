package data


import org.apache.spark.sql.{SparkSession, DataFrame}
import io.github.cdimascio.dotenv.Dotenv

object CloudDataReader {

  def read(spark: SparkSession): DataFrame = {

    val env = Dotenv.configure()
      .directory("./data")
      .load()

    def required(name: String): String =
      Option(env.get(name))
        .filter(_.nonEmpty)
        .getOrElse(
          throw new IllegalArgumentException(s"Missing $name in .env")
        )

    val bucket = "credit-card-fraud-detection"
    val file = "credit_card_transactions-ibm_v2.csv"

    val config = spark.sparkContext.hadoopConfiguration
    val prefix = s"fs.s3a.bucket.$bucket."

    // Authentication
    config.set(prefix + "access.key", required("B2_KEY_ID"))
    config.set(prefix + "secret.key", required("B2_APP_KEY"))

    // Cloud connection
    config.set(prefix + "endpoint", "https://s3.eu-central-003.backblazeb2.com")
    config.set(prefix + "endpoint.region", "eu-central-003")
    config.set(prefix + "path.style.access", "true")
    config.set(prefix + "connection.ssl.enabled", "true")

    config.set(
      prefix + "aws.credentials.provider",
      "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

    // Use classic reader to avoid shutdown socket errors
    config.set(prefix + "input.stream.type", "classic")

    // Reduce Spark logs
    spark.sparkContext.setLogLevel("WARN")

    println("Connecting to Backblaze...")

    val df = spark.read
      .option("header", "true")
      .csv(s"s3a://$bucket/$file")

    println("Cloud dataset initialized successfully!")

    df
  }
}