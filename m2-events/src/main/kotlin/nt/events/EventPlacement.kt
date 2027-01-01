package nt.events

import java.util.UUID

/** Events published by the Betting domain. Two styles, so we can compare them side by side. */
sealed interface BetEvent

/** Event notification: "something happened, ask me if you care". Small, but consumers must call back. */
data class BetPlacedNotification(val betId: String) : BetEvent

/** Event-carried state transfer: the event holds everything a consumer needs. */
data class BetPlaced(
    val schemaVersion: Int,
    val betId: String,
    val customerId: String,
    val game: String,
    val drawId: String,
    val rows: Int,
    val stakeOre: Long,
    val engineRef: String,
) : BetEvent

/**
 * Version 2: place the bet, publish one event, answer the customer.
 *
 * Betting no longer knows who is listening. Consumers subscribe to the topic and process
 * at their own pace. The topic is keyed by customerId, so all of one customer's bets land on
 * the same partition and are seen in order.
 *
 * Note the gap between engine.place() and topic.publish(): if the process dies in between,
 * the event is lost. That's the dual-write problem, and Module 5's outbox example fixes it.
 */
class EventBetPlacement(
    private val engine: GameEngine,
    private val topic: Topic<BetEvent>,
    private val clock: VirtualClock,
    private val thinEvents: Boolean = false,
) {
    /** Betting's own store. In the thin-event style, consumers have to query it. */
    val bets = mutableMapOf<String, Pair<Bet, String>>()
    var queryApiUp = true

    fun place(bet: Bet, traceId: String = UUID.randomUUID().toString()): SyncBetPlacement.Outcome {
        val start = clock.nowMs
        val engineRef = engine.place(bet)
        bets[bet.betId] = bet to engineRef
        clock.advance(2) // appending to a log is cheap
        val event = if (thinEvents) BetPlacedNotification(bet.betId)
        else BetPlaced(1, bet.betId, bet.customerId, bet.game, bet.drawId, bet.rows, bet.stakeOre, engineRef)
        topic.publish(bet.customerId, event, mapOf("traceId" to traceId))
        return SyncBetPlacement.Outcome(true, clock.nowMs - start, "bet ${bet.betId} placed")
    }

    /** The "GetBetDetails" API that thin-event consumers depend on. */
    fun getBet(betId: String): Pair<Bet, String> {
        check(queryApiUp) { "Betting query API unavailable" }
        return bets.getValue(betId)
    }
}

/**
 * My Games (Mine spill) keeps its own read model of a customer's bets, built from events.
 * It never calls Betting when it receives a full BetPlaced. With thin events it has to.
 */
class MyGamesProjection(private val betting: EventBetPlacement? = null) {
    val betsByCustomer = mutableMapOf<String, MutableList<String>>()
    val seen = mutableSetOf<String>()

    fun handle(record: Topic.Record<BetEvent>) {
        val (betId, customerId) = when (val e = record.value) {
            is BetPlaced -> e.betId to e.customerId
            is BetPlacedNotification -> {
                val (bet, _) = requireNotNull(betting) { "thin events need a query API" }.getBet(e.betId)
                bet.betId to bet.customerId
            }
        }
        // Delivery is at-least-once, so the handler must tolerate seeing the same event twice.
        if (!seen.add(betId)) return
        betsByCustomer.getOrPut(customerId) { mutableListOf() } += betId
        log("  [my-games] ${record.headers["traceId"]?.take(8)} added $betId for $customerId")
    }
}
