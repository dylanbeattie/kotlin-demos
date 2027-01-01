package nt.events

/**
 * Event sourcing: the log of what happened to a bet *is* the record; current state is derived.
 *
 * The reference architecture's bet log "holds the different states from creation until fully
 * reconciled" and must be an immutable transaction log (Ref arch §3b). Pottspill phase 2 already
 * works this way: an OrderEvent table, a DynamoDB stream, and an Order View Lambda that builds
 * BetDetail and BetShare views from it (Pottspill, "Bet delivery, Phase 2").
 */
sealed interface BetLogEvent { val betId: String }

data class BetCreated(override val betId: String, val customerId: String, val stakeOre: Long) : BetLogEvent
data class PaymentTaken(override val betId: String, val paymentRef: String) : BetLogEvent
data class PlacedInEngine(override val betId: String, val engineRef: String) : BetLogEvent
data class PrizeAwarded(override val betId: String, val prizeOre: Long) : BetLogEvent
data class PrizePaid(override val betId: String, val payoutRef: String) : BetLogEvent

enum class BetStatus { CREATED, PAID, PLACED, WON, PRIZE_PAID }

data class BetState(
    val betId: String,
    val customerId: String,
    val stakeOre: Long,
    val status: BetStatus,
    val prizeOre: Long = 0,
)

/** State is a left fold over the events. No event is ever updated or deleted. */
fun replay(events: List<BetLogEvent>): BetState? =
    events.fold(null as BetState?) { state, e ->
        when (e) {
            is BetCreated -> BetState(e.betId, e.customerId, e.stakeOre, BetStatus.CREATED)
            is PaymentTaken -> state!!.copy(status = BetStatus.PAID)
            is PlacedInEngine -> state!!.copy(status = BetStatus.PLACED)
            is PrizeAwarded -> state!!.copy(status = BetStatus.WON, prizeOre = e.prizeOre)
            is PrizePaid -> state!!.copy(status = BetStatus.PRIZE_PAID)
        }
    }

/** A reconciliation question, answered from the log alone: which winning bets are still unpaid? */
fun awaitingPayout(log: List<BetLogEvent>): List<String> =
    log.groupBy { it.betId }
        .mapValues { (_, events) -> replay(events) }
        .filterValues { it?.status == BetStatus.WON }
        .keys.toList()
