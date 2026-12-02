package controllers

import javax.inject._
import scala.concurrent.ExecutionContext

import play.api.Configuration
import play.api.db.slick.DatabaseConfigProvider
import play.api.libs.json._
import play.api.mvc._

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.kafka.ProducerSettings
import org.apache.pekko.kafka.scaladsl.Producer
import org.apache.pekko.stream.OverflowStrategy
import org.apache.pekko.stream.scaladsl.{Keep, Source}
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringSerializer}

import slick.jdbc.PostgresProfile
import slick.jdbc.PostgresProfile.api._

import models.{CartRow, CartTable}
import com.smartcart.domain._

@Singleton
class CartController @Inject() (
    cc: ControllerComponents,
    dbConfigProvider: DatabaseConfigProvider,
    actorSystem: ActorSystem,
    config: Configuration
)(implicit ec: ExecutionContext) extends AbstractController(cc) {

  private val db = dbConfigProvider.get[PostgresProfile].db

  private val topic = config.get[String]("pekko.kafka.producer.topic")
  private val producerSettings =
    ProducerSettings(actorSystem, new StringSerializer, new ByteArraySerializer)
      .withBootstrapServers(config.get[String]("pekko.kafka.producer.bootstrap-servers"))

  // Materialized SourceQueue: survives the controller's lifetime
  private val (queue, _) =
    Source
      .queue[CartEvent](bufferSize = 1000, OverflowStrategy.dropHead)
      .map { event =>
        val json = Json.toJson(event).toString
        new ProducerRecord[String, Array[Byte]](
          topic,
          event.userId,
          json.getBytes("UTF-8")
        )
      }
      .toMat(Producer.plainSink(producerSettings))(Keep.both)
      .run()

  // ── Endpoints ─────────────────────────────────────────

  def health: Action[AnyContent] = Action { Ok(Json.obj("status" -> "ok")) }

  def addItem(userId: String, itemId: String, price: BigDecimal): Action[AnyContent] = Action.async {
    val row    = CartRow(0L, userId, itemId, price)
    val insert = (CartTable.query returning CartTable.query.map(_.id)) += row

    db.run(insert)
      .map { _ =>
        queue.offer(ItemAdded(userId, itemId, price))
        Ok(Json.obj("status" -> "added", "userId" -> userId, "itemId" -> itemId, "price" -> price))
      }
      .recover { case e =>
        InternalServerError(Json.obj("error" -> e.getMessage))
      }
  }

  def getCart(userId: String): Action[AnyContent] = Action.async {
    val query = CartTable.query.filter(_.userId === userId).result

    db.run(query)
      .map(rows => Ok(Json.toJson(rows)))
      .recover { case e =>
        InternalServerError(Json.obj("error" -> e.getMessage))
      }
  }

  def removeItem(userId: String, itemId: String): Action[AnyContent] = Action.async {
    val query = CartTable.query
      .filter(r => r.userId === userId && r.itemId === itemId)
      .delete

    db.run(query)
      .map { n =>
        queue.offer(ItemRemoved(userId, itemId))
        Ok(Json.obj("status" -> "removed", "count" -> n))
      }
      .recover { case e =>
        InternalServerError(Json.obj("error" -> e.getMessage))
      }
  }
}