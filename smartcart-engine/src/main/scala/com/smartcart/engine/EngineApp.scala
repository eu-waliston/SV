package com.smartcart.engine

import org.apache.pekko.actor.typed.{ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object EngineApp {

  def main(args: Array[String]): Unit = {
    val system = ActorSystem[Unit](rootBehavior, "smartcart-engine")
    Thread.sleep(5_000)
    system.terminate()
  }

  def rootBehavior: Behavior[Unit] = Behaviors.setup { ctx =>
    import CartActor._

    val cart = ctx.spawn(CartActor("demo-user"), "cart-demo-user")

    val printer = ctx.spawn(
      Behaviors.receiveMessage[CartState] { state =>
        ctx.log.info(s"🛒 Cart [${state.userId}] size=${state.size} total=${state.total}")
        Behaviors.same
      },
      "printer"
    )

    cart ! AddItem("itemA", BigDecimal(29.99), printer)
    cart ! AddItem("itemB", BigDecimal(9.99), printer)
    cart ! AddItem("itemC", BigDecimal(49.99), printer)
    cart ! RemoveItem("itemB", printer)
    cart ! GetState(printer)

    Behaviors.empty
  }
}