package nt.events

import java.util.UUID

/**
 * A simplified lottery bet. Amounts are in øre (1/100 NOK) as Long, never Double.
 * Names follow the reference architecture: the Betting domain places the bet and tells
 * My Games (Mine spill), Analysis and Notification about it (Ref arch §3c, step 7).
 */
data class Bet(
    val betId: String,
    val customerId: String,
    val game: String,
    val drawId: String,
    val rows: Int,
    val stakeOre: Long,
)

fun newBet(customerId: String, rows: Int = 10, game: String = "LOTTO", drawId: String = "2027-W03") =
    Bet("bet-" + UUID.randomUUID().toString().take(8), customerId, game, drawId, rows, rows * 500L)

/** Stand-in for the vendor game engine (NGE for Lotto). Placing a bet here is the irreversible part. */
class GameEngine {
    val placed = mutableListOf<Bet>()
    fun place(bet: Bet): String {
        placed += bet
        return "NGE-${placed.size}"
    }
}

/** Something downstream that wants to know a bet was placed. */
interface BetListener {
    val name: String
    fun betPlaced(bet: Bet)
}

/**
 * A downstream service that can be slow or down. Latency is simulated on a virtual clock
 * so the demo is fast but the arithmetic is honest.
 */
class FlakyService(
    override val name: String,
    val latencyMs: Long,
    private val clock: VirtualClock,
) : BetListener {
    var down = false
    val received = mutableListOf<Bet>()

    override fun betPlaced(bet: Bet) {
        clock.advance(latencyMs)
        if (down) {
            clock.advance(TIMEOUT_MS - latencyMs)
            error("$name timed out after ${TIMEOUT_MS} ms")
        }
        received += bet
    }

    companion object { const val TIMEOUT_MS = 5_000L }
}

class VirtualClock {
    var nowMs = 0L
        private set
    fun advance(ms: Long) { nowMs += ms }
}
