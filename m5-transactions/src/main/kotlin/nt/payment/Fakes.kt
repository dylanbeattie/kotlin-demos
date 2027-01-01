package nt.payment

/*
 * Fakes for the third parties in Paymentv5's purchase flow (Payment §4): RGValidationv5 and the
 * Buypass wallet API. They are deliberately simple and can be told to fail in specific ways.
 *
 * Simplifications to confirm in discovery:
 *  - Buypass answers 409 Conflict for a reused external reference (the payment doc says Paymentv5
 *    relies on this), and offers a status lookup by reference. The lookup is an assumption.
 *  - RG registration and reversal are idempotent per reference.
 */

class Timeout(what: String) : Exception("$what timed out")
class Rejected(what: String) : Exception("$what rejected")
class Conflict(ref: String) : Exception("409 Conflict: reference $ref already used")

/** Thrown by a [Crashpoints] hook to simulate the process dying at that line. */
class SimulatedCrash(point: String) : RuntimeException("process crashed at '$point'")

class Crashpoints {
    private val armed = mutableSetOf<String>()
    fun arm(point: String) { armed += point }
    fun hit(point: String) { if (armed.remove(point)) throw SimulatedCrash(point) }
}

enum class Fault { FAIL, TIMEOUT_BEFORE_APPLY, TIMEOUT_AFTER_APPLY }

class FakeBuypass {
    enum class Status { APPLIED, CANCELLED }

    private val faults = ArrayDeque<Fault?>()
    private val debits = mutableMapOf<String, Pair<String, Long>>()   // ref -> (account, amount)
    private val status = mutableMapOf<String, Status>()
    private val cancelRefs = mutableSetOf<String>()
    val balances = mutableMapOf<String, Long>().withDefault { 100_000L }
    var calls = 0
        private set

    /** Queue up faults for the next calls; null means "behave normally" for that call. */
    fun failNext(vararg f: Fault?) { faults.addAll(f) }

    fun debit(ref: String, account: String, amountOre: Long) = call("Buypass debit") {
        if (ref in debits) throw Conflict(ref)
        debits[ref] = account to amountOre
        status[ref] = Status.APPLIED
        balances[account] = balances.getValue(account) - amountOre
    }

    fun cancel(cancelRef: String, originalRef: String) = call("Buypass cancel") {
        if (!cancelRefs.add(cancelRef)) return@call
        val (account, amount) = debits[originalRef] ?: return@call
        if (status[originalRef] == Status.APPLIED) {
            status[originalRef] = Status.CANCELLED
            balances[account] = balances.getValue(account) + amount
        }
    }

    fun status(ref: String): Status? = status[ref]

    /** Net amount Buypass has taken for [ref]; what reconciliation compares against. */
    fun netDebit(ref: String): Long = if (status[ref] == Status.APPLIED) debits.getValue(ref).second else 0

    fun refs(): Set<String> = debits.keys

    private fun call(what: String, apply: () -> Unit) {
        calls++
        when (faults.removeFirstOrNull()) {
            Fault.FAIL -> throw Rejected(what)
            Fault.TIMEOUT_BEFORE_APPLY -> throw Timeout(what)
            Fault.TIMEOUT_AFTER_APPLY -> { apply(); throw Timeout(what) }   // it worked, but we'll never hear
            null -> apply()
        }
    }
}

class FakeRg(private val limitOre: Long = 50_000) {
    private val registered = mutableMapOf<String, Pair<String, Long>>()   // ref -> (customer, amount)

    fun register(ref: String, customerId: String, amountOre: Long) {
        if (ref in registered) return
        if (consumed(customerId) + amountOre > limitOre) throw Rejected("RG limit")
        registered[ref] = customerId to amountOre
    }

    fun reverse(ref: String) { registered.remove(ref) }

    fun consumed(customerId: String) = registered.values.filter { it.first == customerId }.sumOf { it.second }
    fun amountFor(ref: String) = registered[ref]?.second ?: 0
    fun refs(): Set<String> = registered.keys
}

/** Stands in for IBM MQ / Kafka. Keeps every delivery, including duplicates. */
class FakeBroker {
    data class Message(val id: String, val topic: String, val key: String, val payload: String)
    val delivered = mutableListOf<Message>()
    fun publish(m: Message) { delivered += m }
}
