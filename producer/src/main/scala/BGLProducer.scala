
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerRecord}
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties
import scala.io.Source
import scala.util.Try

object BGLProducer {

  def main(args: Array[String]): Unit = {

    // args: <filePath> <maxLines> <delayMs> <startLine> <endLine> [topic]
    // startLine is 1-based; endLine is inclusive (default: unbounded).
    val filePath =
      args.headOption.getOrElse("../data/raw/BGL.log")

    val maxLines =
      args.lift(1)
        .flatMap(value => Try(value.toInt).toOption)
        .getOrElse(10)

    val delayMs =
      args.lift(2)
        .flatMap(value => Try(value.toLong).toOption)
        .getOrElse(500L)

    val startLine =
      args.lift(3)
        .flatMap(value => Try(value.toInt).toOption)
        .filter(_ >= 1)
        .getOrElse(1)

    val endLine =
      args.lift(4)
        .flatMap(value => Try(value.toInt).toOption)
        .filter(_ >= startLine)
        .getOrElse(Int.MaxValue)

    val topic = args.lift(5).filter(_.nonEmpty).getOrElse("bgl-logs")

    // 2. Configuration du producteur Kafka
    val properties = new Properties()

    properties.put("bootstrap.servers", "localhost:19092")
    properties.put("key.serializer", classOf[StringSerializer].getName)
    properties.put("value.serializer", classOf[StringSerializer].getName)
    properties.put("acks", "all")
    properties.put("retries", "3")

    val producer = new KafkaProducer[String, String](properties)

    var lineCount = 0L
    var sentCount = 0L
    var failedCount = 0L
    var lastError: String = null

    val sendCallback = new Callback {
      override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit = {
        if (exception == null) {
          sentCount += 1
        } else {
          failedCount += 1
          lastError = exception.getMessage
        }
      }
    }

    try {

      // 3. Lecture progressive du fichier BGL
      val source = Source.fromFile(filePath, "UTF-8")

      try {
        val selectedLines = source.getLines()
          .zipWithIndex
          .map { case (l, i) => (l, i + 1L) }
          .filter { case (_, lineNumber) =>
            lineNumber >= startLine && lineNumber <= endLine
          }
          .take(maxLines)

        for ((line, lineNumber) <- selectedLines) {

          lineCount += 1

          // 4. Création et envoi du message Kafka
          val record = new ProducerRecord[String, String](
            topic,
            lineNumber.toString,
            line
          )

          producer.send(record, sendCallback)

          // 5. Simulation d'un flux continu
          if (delayMs > 0) {
            Thread.sleep(delayMs)
          }

          if (lineCount % 1000 == 0) {
            println(s"$lineCount lignes envoyées")
          }
        }

      } finally {
        source.close()
      }

      // 6. Attendre la confirmation des envois
      producer.flush()

      println(
        s"Terminé : $lineCount lignes lues, $sentCount messages confirmés, " +
          s"$failedCount échecs vers le topic $topic"
      )
      if (failedCount > 0) {
        println(s"Dernière erreur d'envoi : $lastError")
        System.exit(1)
      }

    } finally {
      producer.close()
    }
  }
}
