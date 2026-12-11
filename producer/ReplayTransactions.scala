package producer


import java.nio.file.{Files, Paths}
import java.util.Properties
import java.util.concurrent.TimeUnit

import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import scala.jdk.CollectionConverters._

object ReplayTransactions {
  def main(args: Array[String]): Unit = {
    val eventsPerSecond = args.headOption.map(_.toInt).getOrElse(5)
    require(eventsPerSecond > 0, "Replay rate must be positive")

    val messages = Files
      .readAllLines(Paths.get("data", args.lift(1).getOrElse("transactions_sample.jsonl")))
      .asScala
    require(messages.nonEmpty, "The sample file is empty")

    val config = new Properties()
    config.setProperty("bootstrap.servers", "localhost:9092")
    config.setProperty("acks", "all")

    val producer = new KafkaProducer[String, String](
      config,
      new StringSerializer(),
      new StringSerializer()
    )

    val intervalNanos = 1_000_000_000L / eventsPerSecond
    var confirmed = 0

    try {
      val replayStarted = System.nanoTime()

      messages.foreach { json =>
        val sendStarted = System.nanoTime()
        val record = new ProducerRecord[String, String]("card-transactions", json)

        producer.send(record).get()
        confirmed += 1

        val timeRemaining = intervalNanos - (System.nanoTime() - sendStarted)
        if (timeRemaining > 0) {
          TimeUnit.NANOSECONDS.sleep(timeRemaining)
        }
      }

      val elapsedSeconds = (System.nanoTime() - replayStarted) / 1_000_000_000.0
      val measuredRate = confirmed / elapsedSeconds

      println(s"Kafka acknowledged $confirmed messages")
      println(f"Elapsed: $elapsedSeconds%.2f seconds")
      println(f"Measured rate: $measuredRate%.2f events/sec")
    } finally {
      producer.close()
    }
  }
}