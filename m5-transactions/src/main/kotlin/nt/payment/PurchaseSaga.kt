package nt.payment

import java.sql.Connection
import java.sql.SQLIntegrityConstraintViolationException
import java.util.UUID

enum class State(val terminal: Boolean = false) {
    STARTED,
    RG_REGISTERED,
    DEBIT_PENDING,      // we are about to call Buypass, or did and don't know the answer
    DEBITED,
    COMPLETED(true),
    COMPENSATING,
    FAILED(true),
    NEEDS_ATTENTION(true),
}

data class Purchase(
    val id: String,
    val idempotencyKey: String,
    val customerId: String,
    val gameId: String,
    val amountOre: Long,
    val state: State,
    val attempts: Int,
    val reason: String?,
)

class IdempotencyKeyReused(key: String) : Exception("idempotency key $key was used for a different request")

/**
 * The same purchase as an explicit, orchestrated saga.
 *
 * Three changes from [NaivePurchase]:
 *  1. Every step's outcome is written to the purchase table *before* moving on, so a crash
 *     loses nothing: [recover] picks up any purchase that isn't in a terminal state.
 *  2. The client's idempotency key is a unique column. A retry finds the existing purchase
 *     and continues it rather than starting a second one.
 *  3. A timeout is recorded as "don't know yet" (DEBIT_PENDING), and resolved by asking
 *     Buypass what happened, rather than by guessing and compensating.
 *
 * The last step writes the "purchase completed" event to an outbox table in the same
 * transaction as the COMPLETED state, replacing Paymentv5's separate log to IBM MQ.
 */
class PurchaseSaga(
    private val db: Db,
    private val rg: FakeRg,
    private val buypass: FakeBuypass,
    private val crash: Crashpoints = Crashpoints(),
    private val maxDebitAttempts: Int = 3,
) {
    init {
        db.exec(
            """create table if not exists purchase (
                 id varchar primary key, idempotency_key varchar unique not null,
                 customer_id varchar, game_id varchar, amount_ore bigint,
                 state varchar, attempts int, reason varchar)"""
        )
        Outbox.createTable(db)
    }

    /** The API entry point. Safe to call again with the same key after any failure. */
    fun purchase(idempotencyKey: String, customerId: String, gameId: String, amountOre: Long): Purchase {
        val p = insertOrGet(idempotencyKey, customerId, gameId, amountOre)
        return drive(p)
    }

    /** Run by a scheduler: finish or unwind everything a crash or timeout left in flight. */
    fun recover(): List<Purchase> =
        db.query("select * from purchase where state not in ('COMPLETED','FAILED','NEEDS_ATTENTION')", map = ::toPurchase)
            .map(::drive)

    fun get(id: String): Purchase = db.query("select * from purchase where id = ?", id, map = ::toPurchase).single()

    private fun drive(start: Purchase): Purchase {
        var p = start
        while (!p.state.terminal) {
            p = when (p.state) {
                State.STARTED -> registerRg(p)
                State.RG_REGISTERED -> save(p, State.DEBIT_PENDING)   // record the intent before calling out
                State.DEBIT_PENDING -> debit(p) ?: return p           // null: outcome unknown, try again later
                State.DEBITED -> complete(p)
                State.COMPENSATING -> compensate(p) ?: return p
                else -> error("unreachable")
            }
        }
        return p
    }

    private fun registerRg(p: Purchase): Purchase =
        try {
            rg.register(p.id, p.customerId, p.amountOre)
            crash.hit("after-rg")
            save(p, State.RG_REGISTERED)
        } catch (e: Rejected) {
            save(p, State.FAILED, reason = e.message)
        }

    private fun debit(p: Purchase): Purchase? {
        // Before (re)trying, ask whether an earlier attempt already went through.
        when (buypass.status(p.id)) {
            FakeBuypass.Status.APPLIED -> return save(p, State.DEBITED)
            FakeBuypass.Status.CANCELLED -> return save(p, State.COMPENSATING)
            null -> {}
        }
        if (p.attempts >= maxDebitAttempts) return save(p, State.COMPENSATING, reason = "Buypass unreachable")
        return try {
            buypass.debit(p.id, p.customerId, p.amountOre)   // the purchase id is the external reference
            crash.hit("after-debit")
            save(p, State.DEBITED)
        } catch (e: Rejected) {
            save(p, State.COMPENSATING, reason = e.message)
        } catch (e: Timeout) {
            save(p, State.DEBIT_PENDING, attempts = p.attempts + 1)
            null
        }
    }

    /** Compensations are idempotent too: they may run more than once after a crash. */
    private fun compensate(p: Purchase): Purchase? =
        try {
            if (buypass.status(p.id) == FakeBuypass.Status.APPLIED) buypass.cancel("${p.id}-cancel", p.id)
            rg.reverse(p.id)
            save(p, State.FAILED)
        } catch (e: Timeout) {
            val next = p.attempts + 1
            if (next >= maxDebitAttempts * 2) save(p, State.NEEDS_ATTENTION, attempts = next, reason = "compensation stuck")
            else { save(p, State.COMPENSATING, attempts = next); null }
        }

    private fun complete(p: Purchase): Purchase = db.tx { c ->
        val done = c.update(p, State.COMPLETED)
        Outbox.add(c, topic = "nt.payment.purchase-completed", key = p.customerId,
            payload = """{"purchaseId":"${p.id}","gameId":"${p.gameId}","amountOre":${p.amountOre}}""")
        crash.hit("before-commit")   // a crash here rolls back both writes together
        done
    }

    private fun insertOrGet(key: String, customerId: String, gameId: String, amountOre: Long): Purchase {
        val id = "pur-" + UUID.randomUUID().toString().take(8)
        try {
            db.exec(
                "insert into purchase values (?, ?, ?, ?, ?, 'STARTED', 0, null)",
                id, key, customerId, gameId, amountOre,
            )
        } catch (e: SQLIntegrityConstraintViolationException) {
            // Already seen this key. Fall through and continue the existing purchase.
        }
        val existing = db.query("select * from purchase where idempotency_key = ?", key, map = ::toPurchase).single()
        if (existing.customerId != customerId || existing.gameId != gameId || existing.amountOre != amountOre)
            throw IdempotencyKeyReused(key)
        return existing
    }

    private fun save(p: Purchase, state: State, attempts: Int = p.attempts, reason: String? = p.reason) =
        db.tx { it.update(p, state, attempts, reason) }

    private fun Connection.update(p: Purchase, state: State, attempts: Int = p.attempts, reason: String? = p.reason): Purchase {
        exec("update purchase set state = ?, attempts = ?, reason = ? where id = ?", state.name, attempts, reason, p.id)
        return p.copy(state = state, attempts = attempts, reason = reason)
    }

    private fun toPurchase(rs: java.sql.ResultSet) = Purchase(
        rs.getString("id"), rs.getString("idempotency_key"), rs.getString("customer_id"),
        rs.getString("game_id"), rs.getLong("amount_ore"), State.valueOf(rs.getString("state")),
        rs.getInt("attempts"), rs.getString("reason"),
    )
}
