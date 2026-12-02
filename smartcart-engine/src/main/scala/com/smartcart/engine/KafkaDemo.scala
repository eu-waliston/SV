package com.smartcart.engine

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.kafka.ProducerSettings
import org.apache.pekko.kafka.scaladsl.Producer
import org.apache.pekko.stream.scaladsl.Source
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringSerializer}

import play.api.libs.json.Json
import com.smartcart.domain._

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}

/**
 * Envia eventos de exemplo para o tópico "cart-events" sem precisar do Play.
 * Útil para testar o pipeline Akka → Kafka → Spark isoladamente.
 */
object KafkaDemo {
  def main(args: Array[String]): Unit = {
    implicit val system: ActorSystem = ActorSystem("kafka-demo")
    implicit val ec: ExecutionContext = system.dispatcher

    val producerSettings =
      ProducerSettings(system, new StringSerializer, new ByteArraySerializer)
        .withBootstrapServers("localhost:9092")

    val events: Seq[CartEvent] = Seq(
      ItemAdded("user1", "itemA", BigDecimal(29.99)),
      ItemAdded("user2", "itemA", BigDecimal(29.99)),
      ItemAdded("user3", "itemB", BigDecimal(9.99)),
      ItemAdded("user1", "itemC", BigDecimal(49.99)),
      ItemRemoved("user2", "itemA"),
      PurchaseCompleted("user1", "itemA", BigDecimal(29.99))
    )

    val done = Source(events)
      .map { event =>
        val json = Json.toJson(event).toString
        println(s"→ sending: $json")
        new ProducerRecord[String, Array[Byte]](
          "cart-events",
          event.userId,
          json.getBytes("UTF-8")
        )
      }
      .runWith(Producer.plainSink(producerSettings))

    Await.result(done, 30.seconds)
    println("✅ All events sent.")
    system.terminate()
  }
}