package nt.payment

data class PurchaseRequest(val externalRef: String, val customerId: String, val gameId: String, val amountOre: Long)

enum class Outcome { OK, FAILED, UNKNOWN }

/**
 * Today's shape: Paymentv5's purchase as described in the payment architecture doc (Payment §4).
 *
 *   register RG -> debit Buypass -> log to MQ
 *   Buypass error:   reverse RG
 *   Buypass timeout: cancel the debit with reference "<ref>_1" (then reverse RG: inferred, not in the doc)
 *   cancel timeout:  give up; someone follows up by hand
 *
 * Nothing is written down between steps. The plan for undoing things lives in this method's
 * stack frame, so if the process dies, the plan dies with it. That's what makes it an
 * *implicit* saga.
 */
class NaivePurchase(
    private val rg: FakeRg,
    private val buypass: FakeBuypass,
    private val broker: FakeBroker,
    private val crash: Crashpoints = Crashpoints(),
) {
    val manualFollowUp = mutableListOf<String>()

    fun purchase(req: PurchaseRequest): Outcome {
        val ref = req.externalRef
        try {
            rg.register(ref, req.customerId, req.amountOre)
        } catch (e: Rejected) {
            return Outcome.FAILED
        }
        crash.hit("after-rg")

        try {
            buypass.debit(ref, req.customerId, req.amountOre)
        } catch (e: Rejected) {
            rg.reverse(ref)
            return Outcome.FAILED
        } catch (e: Conflict) {
            // A reused reference. Was it our own earlier attempt that succeeded? We can't tell.
            rg.reverse(ref)
            return Outcome.FAILED
        } catch (e: Timeout) {
            return try {
                buypass.cancel(ref + "_1", ref)
                rg.reverse(ref)
                Outcome.FAILED
            } catch (e: Timeout) {
                manualFollowUp += ref
                Outcome.UNKNOWN
            }
        }
        crash.hit("after-debit")

        broker.publish(FakeBroker.Message(ref, "purchases", req.customerId, "${req.gameId}:${req.amountOre}"))
        return Outcome.OK
    }
}
