package models

import play.api.libs.json.{Json, OFormat}
import slick.jdbc.PostgresProfile.api._

case class CartRow(id: Long, userId: String, itemId: String, price: BigDecimal)

object CartRow {
  implicit val format: OFormat[CartRow] = Json.format[CartRow]
}

class CartTable(tag: Tag) extends Table[CartRow](tag, "cart_items") {
  def id     = column[Long]("id", O.PrimaryKey, O.AutoInc)
  def userId = column[String]("user_id")
  def itemId = column[String]("item_id")
  def price  = column[BigDecimal]("price")
  def *      = (id, userId, itemId, price) <> (CartRow.tupled, CartRow.unapply)
}

object CartTable {
  val query = TableQuery[CartTable]
}