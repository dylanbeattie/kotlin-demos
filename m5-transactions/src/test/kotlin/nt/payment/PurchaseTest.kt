package nt.payment

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * Each test is a failure scenario from the course, written as an assertion about the
 * reconciliation invariant: what Buypass took equals what RG counted.
 */
class NaivePurchaseTest {
    private val rg = FakeRg()
    private val buypass = FakeBuypass()
    private val broker = FakeBroker()
    private val crash = Crashpoints()
    private val naive = NaivePurchase(rg, buypass, broker, crash)
    private val req = PurchaseRequest("ext-1", "cust-1", "LOTTO", 5_000)

    @Test
    fun `happy path is consistent`() {
        assertEquals(Outcome.OK, naive.purchase(req))
        assertTrue(Reconciliation.check(buypass, rg).isEmpty())
    }

    @Test
    fun `a crash after RG registration leaves the RG ledger drifting`() {
        crash.arm("after-rg")
        assertFailsWith<SimulatedCrash> { naive.purchase(req) }
        assertEquals(1, Reconciliation.check(buypass, rg).size)
    }

    @Test
    fun `debit and cancel both timing out leaves money taken with no bet`() {
        buypass.failNext(Fault.TIMEOUT_AFTER_APPLY, Fault.TIMEOUT_BEFORE_APPLY)
        assertEquals(Outcome.UNKNOWN, naive.purchase(req))
        assertEquals(listOf("ext-1"), naive.manualFollowUp)
        assertEquals(0, broker.delivered.size)
        assertEquals(95_000, buypass.balances.getValue("cust-1"))
        assertEquals(1, Reconciliation.check(buypass, rg, betRefs = emptySet()).size)
    }

    @Test
    fun `a retry after a lost response reverses RG for a debit that happened`() {
        crash.arm("after-debit")
        assertFailsWith<SimulatedCrash> { naive.purchase(req) }
        assertEquals(Outcome.FAILED, naive.purchase(req))
        assertEquals(1, Reconciliation.check(buypass, rg).size)
    }
}

class PurchaseSagaTest {
    private val rg = FakeRg()
    private val buypass = FakeBuypass()
    private val crash = Crashpoints()
    private val db = Db()
    private val saga = PurchaseSaga(db, rg, buypass, crash)

    private fun buy(key: String = "k1") = saga.purchase(key, "cust-1", "LOTTO", 5_000)

    @Test
    fun `happy path completes and writes one outbox row`() {
        assertEquals(State.COMPLETED, buy().state)
        assertEquals(1, Outbox.pending(db))
        assertTrue(Reconciliation.check(buypass, rg).isEmpty())
    }

    @Test
    fun `recovery finishes a purchase interrupted at every crash point`() {
        for (point in listOf("after-rg", "after-debit", "before-commit")) {
            val db = Db()
            val rg = FakeRg()
            val buypass = FakeBuypass()
            val crash = Crashpoints().apply { arm(point) }
            assertFailsWith<SimulatedCrash> { PurchaseSaga(db, rg, buypass, crash).purchase("k", "c", "LOTTO", 5_000) }

            val recovered = PurchaseSaga(db, rg, buypass).recover().single()
            assertEquals(State.COMPLETED, recovered.state, point)
            assertEquals(1, Outbox.pending(db), point)
            assertTrue(Reconciliation.check(buypass, rg).isEmpty(), point)
        }
    }

    @Test
    fun `a timeout is pending, not failed, and a retry with the same key completes without a second debit`() {
        buypass.failNext(Fault.TIMEOUT_AFTER_APPLY)
        val first = buy()
        assertEquals(State.DEBIT_PENDING, first.state)

        val second = buy()
        assertEquals(State.COMPLETED, second.state)
        assertEquals(first.id, second.id)
        assertEquals(95_000, buypass.balances.getValue("cust-1"))
        assertTrue(Reconciliation.check(buypass, rg).isEmpty())
    }

    @Test
    fun `a timeout before Buypass applied the debit is retried`() {
        buypass.failNext(Fault.TIMEOUT_BEFORE_APPLY)
        assertEquals(State.DEBIT_PENDING, buy().state)
        assertEquals(State.COMPLETED, saga.recover().single().state)
        assertEquals(95_000, buypass.balances.getValue("cust-1"))
    }

    @Test
    fun `Buypass unreachable for too long compensates RG`() {
        buypass.failNext(Fault.TIMEOUT_BEFORE_APPLY, Fault.TIMEOUT_BEFORE_APPLY, Fault.TIMEOUT_BEFORE_APPLY)
        repeat(3) { buy() }
        val p = saga.get(buy().id)
        assertEquals(State.FAILED, p.state)
        assertEquals(0, rg.consumed("cust-1"))
        assertTrue(Reconciliation.check(buypass, rg).isEmpty())
    }

    @Test
    fun `a rejected debit compensates RG and publishes nothing`() {
        buypass.failNext(Fault.FAIL)
        val p = buy()
        assertEquals(State.FAILED, p.state)
        assertEquals(0, rg.consumed("cust-1"))
        assertEquals(0, Outbox.pending(db))
    }

    @Test
    fun `an RG limit breach fails before any money moves`() {
        val p = saga.purchase("big", "cust-1", "LOTTO", 60_000)
        assertEquals(State.FAILED, p.state)
        assertEquals(0, buypass.calls)
    }

    @Test
    fun `reusing a key for a different request is refused`() {
        buy()
        assertFailsWith<IdempotencyKeyReused> { saga.purchase("k1", "cust-1", "LOTTO", 9_000) }
    }
}

class OutboxTest {
    @Test
    fun `dual write loses the event when the process dies between commit and publish`() {
        val broker = FakeBroker()
        val crash = Crashpoints().apply { arm("between-commit-and-publish") }
        assertFailsWith<SimulatedCrash> { DualWrite(Db(), broker, crash).complete("p1") }
        assertEquals(0, broker.delivered.size)
    }

    @Test
    fun `relay crash causes a duplicate delivery and the inbox absorbs it`() {
        val db = Db()
        PurchaseSaga(db, FakeRg(), FakeBuypass()).purchase("k1", "cust-1", "LOTTO", 5_000)
        val broker = FakeBroker()
        val crash = Crashpoints().apply { arm("after-publish") }
        assertFailsWith<SimulatedCrash> { OutboxRelay(db, broker, crash).publishPending() }
        OutboxRelay(db, broker).publishPending()
        assertEquals(2, broker.delivered.size)
        assertEquals(0, Outbox.pending(db))

        val consumerDb = Db()
        val inbox = Inbox(consumerDb, "test")
        val results = broker.delivered.map { m -> inbox.process(m) {} }
        assertEquals(listOf(true, false), results)
    }
}
