import data.CloudDataReader


import org.apache.spark.sql.SparkSession

object Main {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession
      .builder()
      .appName("CardSignal")
      .master("local[*]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    try {

      println("Starting cloud reader...")

      val df = CloudDataReader.read(spark)

      println("Displaying schema...")
      df.printSchema()

      println("Reading first 5 rows...")
      df.show(10000)

    } finally spark.stop()
  }
}
