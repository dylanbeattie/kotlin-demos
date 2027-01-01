package nt.events

/**
 * Version 1: request/response all the way down.
 *
 * Bet placement calls every interested party in turn before answering the customer.
 * Look for three kinds of coupling:
 *  - temporal: every listener must be up *now* for the purchase to succeed;
 *  - spatial: Betting knows who all its consumers are and where they live;
 *  - latency: the customer waits for the sum of everyone's response time.
 */
class SyncBetPlacement(
    private val engine: GameEngine,
    private val listeners: List<BetListener>,
    private val clock: VirtualClock,
) {
    data class Outcome(val ok: Boolean, val elapsedMs: Long, val message: String)

    fun place(bet: Bet): Outcome {
        val start = clock.nowMs
        return try {
            engine.place(bet)
            listeners.forEach { it.betPlaced(bet) }
            Outcome(true, clock.nowMs - start, "bet ${bet.betId} placed")
        } catch (e: Exception) {
            // The bet is already in the game engine, but the customer is told it failed.
            Outcome(false, clock.nowMs - start, "purchase failed: ${e.message}")
        }
    }
}
