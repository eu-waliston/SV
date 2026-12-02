package com.smartcart.domain

import play.api.libs.json._

sealed trait CartEvent {
  def userId: String
  def itemId: String
  def timestamp: Long
}

case class ItemAdded(
  userId: String,
  itemId: String,
  price: BigDecimal,
  timestamp: Long = System.currentTimeMillis()
) extends CartEvent

case class ItemRemoved(
  userId: String,
  itemId: String,
  timestamp: Long = System.currentTimeMillis()
) extends CartEvent

case class PurchaseCompleted(
  userId: String,
  itemId: String,
  price: BigDecimal,
  timestamp: Long = System.currentTimeMillis()
) extends CartEvent

object CartEvent {

  implicit val itemAddedFormat: OFormat[ItemAdded]             = Json.format[ItemAdded]
  implicit val itemRemovedFormat: OFormat[ItemRemoved]         = Json.format[ItemRemoved]
  implicit val purchaseCompletedFormat: OFormat[PurchaseCompleted] = Json.format[PurchaseCompleted]

  // Discriminated union with explicit "eventType" field for Kafka/Spark
  implicit val format: Format[CartEvent] = new Format[CartEvent] {
    def reads(json: JsValue): JsResult[CartEvent] =
      (json \ "eventType").asOpt[String] match {
        case Some("ItemAdded")         => json.validate[ItemAdded]
        case Some("ItemRemoved")       => json.validate[ItemRemoved]
        case Some("PurchaseCompleted") => json.validate[PurchaseCompleted]
        case Some(other)               => JsError(s"Unknown event type: $other")
        case None                      => JsError("Missing 'eventType' field")
      }

    def writes(event: CartEvent): JsValue = {
      val base: JsObject = event match {
        case e: ItemAdded         => Json.toJson(e)
        case e: ItemRemoved       => Json.toJson(e)
        case e: PurchaseCompleted => Json.toJson(e)
      }
      base + ("eventType" -> JsString(event.getClass.getSimpleName.stripSuffix("$")))
    }
  }
}