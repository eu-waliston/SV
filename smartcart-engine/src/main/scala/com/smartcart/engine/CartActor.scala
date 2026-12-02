package com.smartcart.engine

import org.apache.pekko.actor.typed.{ActorRef, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object CartActor {

  // ── Commands ──────────────────────────────────────────
  sealed trait Command
  final case class AddItem(itemId: String, price: BigDecimal, replyTo: ActorRef[CartState]) extends Command
  final case class RemoveItem(itemId: String, replyTo: ActorRef[CartState])                 extends Command
  final case class GetState(replyTo: ActorRef[CartState])                                   extends Command
  final case class CompletePurchase(replyTo: ActorRef[PurchaseResult])                      extends Command

  // ── Responses ─────────────────────────────────────────
  final case class CartState(userId: String, items: Map[String, BigDecimal]) {
    def total: BigDecimal = items.values.sum
    def size: Int         = items.size
  }
  final case class PurchaseResult(revenue: BigDecimal, itemCount: Int)

  // ── Behavior ──────────────────────────────────────────
  def apply(userId: String): Behavior[Command] = Behaviors.setup { _ =>
    def active(items: Map[String, BigDecimal]): Behavior[Command] =
      Behaviors.receiveMessage {

        case AddItem(itemId, price, replyTo) =>
          val updated = items + (itemId -> price)
          replyTo ! CartState(userId, updated)
          active(updated)

        case RemoveItem(itemId, replyTo) =>
          val updated = items - itemId
          replyTo ! CartState(userId, updated)
          active(updated)

        case GetState(replyTo) =>
          replyTo ! CartState(userId, items)
          Behaviors.same

        case CompletePurchase(replyTo) =>
          replyTo ! PurchaseResult(items.values.sum, items.size)
          active(Map.empty)
      }

    active(Map.empty)
  }
}