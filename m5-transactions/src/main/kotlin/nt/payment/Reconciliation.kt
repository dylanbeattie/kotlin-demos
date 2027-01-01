package nt.payment

/**
 * The safety net under every saga: compare what each party believes happened.
 *
 * The reference architecture gives Payment the job of reconciling "payments with internal RG
 * and 3rd party payment vendor", and Betting the job of reconciling bets against the game
 * engine (Ref arch §3a). Here, for every reference any party knows about:
 *  - the amount Buypass took must equal the amount counted against the RG limit;
 *  - if [betRefs] is given, money taken must have a bet to show for it.
 */
object Reconciliation {
    data class Mismatch(val ref: String, val problem: String) {
        override fun toString() = "$ref: $problem"
    }

    fun check(buypass: FakeBuypass, rg: FakeRg, betRefs: Set<String>? = null): List<Mismatch> =
        (buypass.refs() + rg.refs()).sorted().mapNotNull { ref ->
            val taken = buypass.netDebit(ref)
            val counted = rg.amountFor(ref)
            when {
                taken != counted -> Mismatch(ref, "Buypass took ${nok(taken)}, RG counted ${nok(counted)}")
                betRefs != null && taken > 0 && ref !in betRefs -> Mismatch(ref, "${nok(taken)} taken, no bet placed")
                else -> null
            }
        }
}

fun nok(ore: Long) = "NOK %d.%02d".format(ore / 100, ore % 100)
