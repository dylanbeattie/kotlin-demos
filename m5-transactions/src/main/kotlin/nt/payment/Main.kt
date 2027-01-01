package nt.payment

/**
 * Module 5 worked examples, built on Paymentv5's purchase flow.
 *
 *   ./gradlew :m5-transactions:run --args="naive-crash"    process dies between RG and Buypass
 *   ./gradlew :m5-transactions:run --args="naive-timeout"  debit and cancel both time out
 *   ./gradlew :m5-transactions:run --args="naive-retry"    client retries; Buypass says 409
 *   ./gradlew :m5-transactions:run --args="saga-crash"     same crash, explicit saga, recovery job
 *   ./gradlew :m5-transactions:run --args="saga-retry"     timeout, then a client retry with the same key
 *   ./gradlew :m5-transactions:run --args="saga-rejected"  Buypass says no; compensate RG
 *   ./gradlew :m5-transactions:run --args="dual-write"     commit then publish, crash in between
 *   ./gradlew :m5-transactions:run --args="outbox"         relay crash, duplicate delivery, inbox dedupe
 *   ./gradlew :m5-transactions:run                         all of the above
 */
fun main(args: Array<String>) {
    val scenarios = linkedMapOf(
        "naive-crash" to ::naiveCrash,
        "naive-timeout" to ::naiveTimeout,
        "naive-retry" to ::naiveRetry,
        "saga-crash" to ::sagaCrash,
        "saga-retry" to ::sagaRetry,
        "saga-rejected" to ::sagaRejected,
        "dual-write" to ::dualWrite,
        "outbox" to ::outbox,
    )
    val chosen = args.firstOrNull()?.let { listOf(it) } ?: scenarios.keys.toList()
    for (name in chosen) {
        val scenario = scenarios[name] ?: error("unknown scenario '$name'; try one of ${scenarios.keys}")
        println("\n=== $name ===")
        scenario()
    }
}

private fun req(ref: String = "ext-1001") = PurchaseRequest(ref, "cust-42", "LOTTO", 5_000)

private fun report(buypass: FakeBuypass, rg: FakeRg, betRefs: Set<String>? = null) {
    val mismatches = Reconciliation.check(buypass, rg, betRefs)
    println("  reconciliation: " + if (mismatches.isEmpty()) "clean" else mismatches.joinToString("; "))
}

private fun survive(block: () -> Unit) =
    try { block() } catch (e: SimulatedCrash) { println("  !! ${e.message}") }

fun naiveCrash() {
    val (rg, buypass, broker, crash) = World()
    crash.arm("after-rg")
    survive { NaivePurchase(rg, buypass, broker, crash).purchase(req()) }
    println("  The compensation plan was on the stack. Nothing will ever undo the RG registration.")
    report(buypass, rg)
}

fun naiveTimeout() {
    val (rg, buypass, broker, _) = World()
    buypass.failNext(Fault.TIMEOUT_AFTER_APPLY, Fault.TIMEOUT_BEFORE_APPLY)
    val naive = NaivePurchase(rg, buypass, broker)
    println("  outcome: ${naive.purchase(req())}; manual follow-up: ${naive.manualFollowUp}")
    println("  balance: ${nok(buypass.balances.getValue("cust-42"))}; purchase events: ${broker.delivered.size}")
    println("  Someone has to find this one by hand.")
    report(buypass, rg, betRefs = broker.delivered.map { it.id }.toSet())
}

fun naiveRetry() {
    val (rg, buypass, broker, crash) = World()
    val naive = NaivePurchase(rg, buypass, broker, crash)
    crash.arm("after-debit")
    survive { naive.purchase(req()) }
    println("  The app never got an answer, so it retries with the same reference:")
    println("  outcome: ${naive.purchase(req())}")
    println("  balance: ${nok(buypass.balances.getValue("cust-42"))}; purchase events: ${broker.delivered.size}")
    println("  The 409 prevented a double debit, but the customer was told it failed and RG was reversed.")
    report(buypass, rg, betRefs = broker.delivered.map { it.id }.toSet())
}

fun sagaCrash() {
    val (rg, buypass, _, crash) = World()
    val db = Db()
    crash.arm("after-debit")
    survive { PurchaseSaga(db, rg, buypass, crash).purchase("key-1", "cust-42", "LOTTO", 5_000) }
    println("  After restart, a new process runs the recovery job:")
    PurchaseSaga(db, rg, buypass).recover().forEach { println("  recovered ${it.id}: ${it.state}") }
    println("  outbox rows waiting for the relay: ${Outbox.pending(db)}")
    report(buypass, rg)
}

fun sagaRetry() {
    val (rg, buypass, _, _) = World()
    val saga = PurchaseSaga(Db(), rg, buypass)
    buypass.failNext(Fault.TIMEOUT_AFTER_APPLY)
    val first = saga.purchase("key-1", "cust-42", "LOTTO", 5_000)
    println("  first call: ${first.state} (tell the client 202 Accepted, not 'failed')")
    val second = saga.purchase("key-1", "cust-42", "LOTTO", 5_000)
    println("  retry with the same key: ${second.state}, same purchase: ${first.id == second.id}")
    println("  Buypass calls: ${buypass.calls}; balance: ${nok(buypass.balances.getValue("cust-42"))}")
    report(buypass, rg)
}

fun sagaRejected() {
    val (rg, buypass, _, _) = World()
    val db = Db()
    buypass.failNext(Fault.FAIL)
    val p = PurchaseSaga(db, rg, buypass).purchase("key-1", "cust-42", "LOTTO", 5_000)
    println("  ${p.state}: ${p.reason}; RG consumed: ${nok(rg.consumed("cust-42"))}; outbox rows: ${Outbox.pending(db)}")
    report(buypass, rg)
}

fun dualWrite() {
    val db = Db()
    val broker = FakeBroker()
    val crash = Crashpoints().apply { arm("between-commit-and-publish") }
    survive { DualWrite(db, broker, crash).complete("pur-1") }
    val rows = db.query("select count(*) from completed_purchase") { it.getInt(1) }.single()
    println("  purchases completed in the database: $rows; events published: ${broker.delivered.size}")
    println("  My Games, Analysis and Notification will never hear about this purchase.")
}

fun outbox() {
    val (rg, buypass, broker, crash) = World()
    val paymentDb = Db()
    PurchaseSaga(paymentDb, rg, buypass).purchase("key-1", "cust-42", "LOTTO", 5_000)

    crash.arm("after-publish")
    survive { OutboxRelay(paymentDb, broker, crash).publishPending() }
    OutboxRelay(paymentDb, broker).publishPending()
    println("  deliveries: ${broker.delivered.size} (same message id twice: ${broker.delivered.map { it.id }.distinct().size == 1})")

    val myGamesDb = Db()
    myGamesDb.exec("create table bets (purchase_id varchar)")
    val inbox = Inbox(myGamesDb, "my_games")
    broker.delivered.forEach { m ->
        val fresh = inbox.process(m) { c -> c.exec("insert into bets values (?)", m.key) }
        println("  my-games received ${m.id.take(8)}: ${if (fresh) "processed" else "duplicate, skipped"}")
    }
    println("  rows in My Games: ${myGamesDb.query("select count(*) from bets") { it.getInt(1) }.single()}")
}

/** A fresh set of fakes per scenario. */
private data class World(
    val rg: FakeRg = FakeRg(),
    val buypass: FakeBuypass = FakeBuypass(),
    val broker: FakeBroker = FakeBroker(),
    val crash: Crashpoints = Crashpoints(),
)
