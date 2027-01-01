package nt.events

/**
 * Module 2 worked example: replacing request/response with events.
 *
 *   ./gradlew :m2-events:run --args="sync"          request/response chain, one listener down
 *   ./gradlew :m2-events:run --args="events"        same purchase, publishing one event instead
 *   ./gradlew :m2-events:run --args="thin"          thin notification events bring the coupling back
 *   ./gradlew :m2-events:run --args="replay"        rebuild a read model from the log
 *   ./gradlew :m2-events:run --args="sourcing"      bet state as a fold over the bet log
 *   ./gradlew :m2-events:run                        all of the above
 */
fun main(args: Array<String>) {
    val scenarios = mapOf(
        "sync" to ::syncScenario,
        "events" to ::eventScenario,
        "thin" to ::thinEventScenario,
        "replay" to ::replayScenario,
        "sourcing" to ::eventSourcingScenario,
    )
    val chosen = args.firstOrNull()?.let { listOf(it) } ?: scenarios.keys.toList()
    for (name in chosen) {
        val scenario = scenarios[name] ?: error("unknown scenario '$name'; try one of ${scenarios.keys}")
        println("\n=== $name ===")
        scenario()
    }
}

fun syncScenario() {
    val clock = VirtualClock()
    val engine = GameEngine()
    val myGames = FlakyService("my-games", 120, clock)
    val analysis = FlakyService("analysis", 300, clock)
    val notification = FlakyService("notification", 80, clock)
    val placement = SyncBetPlacement(engine, listOf(myGames, analysis, notification), clock)

    log("All listeners up:")
    val first = placement.place(newBet("cust-1"))
    log("  " + first.describe())

    notification.down = true
    log("Notification service down:")
    val second = placement.place(newBet("cust-2"))
    log("  " + second.describe())
    val toldOk = listOf(first, second).count { it.ok }
    log("  bets in game engine: ${engine.placed.size}; bets the customer was told succeeded: $toldOk")

    val perDependency = 0.999
    log("If each of 4 synchronous dependencies is up %.1f%% of the time, the purchase is up %.2f%%"
        .format(perDependency * 100, Math.pow(perDependency, 4.0) * 100))
}

fun eventScenario() {
    val clock = VirtualClock()
    val engine = GameEngine()
    val topic = Topic<BetEvent>("nt.betting.bet-placed")
    val placement = EventBetPlacement(engine, topic, clock)
    val myGames = MyGamesProjection()
    val notified = mutableListOf<String>()
    val myGamesConsumer = Consumer(topic, "my-games", myGames::handle)
    val notificationConsumer = Consumer(topic, "notification") { notified += it.key }

    notificationConsumer.available = false
    log("Notification consumer down. Placing three bets:")
    repeat(3) { i -> log("  " + placement.place(newBet("cust-$i")).describe()) }

    myGamesConsumer.drain()
    log("  notification lag: ${topic.lag("notification")} events waiting")

    log("Notification consumer back:")
    notificationConsumer.available = true
    log("  caught up on ${notificationConsumer.drain()} events; lag now ${topic.lag("notification")}")
}

fun thinEventScenario() {
    val clock = VirtualClock()
    val topic = Topic<BetEvent>("nt.betting.bet-placed")
    val placement = EventBetPlacement(GameEngine(), topic, clock, thinEvents = true)
    val myGames = MyGamesProjection(placement)
    val consumer = Consumer(topic, "my-games", myGames::handle)

    placement.place(newBet("cust-1"))
    placement.queryApiUp = false
    log("Betting's query API is down; My Games receives a thin BetPlacedNotification:")
    consumer.drain()
    log("  my-games lag: ${topic.lag("my-games")}. Async transport, but still temporally coupled.")
    placement.queryApiUp = true
    consumer.drain()
    log("  query API back; lag: ${topic.lag("my-games")}")
}

fun replayScenario() {
    val clock = VirtualClock()
    val topic = Topic<BetEvent>("nt.betting.bet-placed")
    val placement = EventBetPlacement(GameEngine(), topic, clock)
    repeat(5) { placement.place(newBet("cust-${it % 2}")) }

    val firstView = MyGamesProjection()
    Consumer(topic, "my-games", firstView::handle).drain()

    log("My Games ships a bug fix and rebuilds its read model from offset 0:")
    topic.resetToEarliest("my-games")
    val rebuilt = MyGamesProjection()
    Consumer(topic, "my-games", rebuilt::handle).drain()
    log("  rebuilt view matches: ${rebuilt.betsByCustomer == firstView.betsByCustomer}")
    log("  (this only works if the topic's retention covers the history you need)")
}

fun eventSourcingScenario() {
    val log = listOf(
        BetCreated("bet-1", "cust-1", 5_000),
        PaymentTaken("bet-1", "bp-123"),
        PlacedInEngine("bet-1", "SBE-77"),
        BetCreated("bet-2", "cust-2", 2_000),
        PaymentTaken("bet-2", "bp-124"),
        PlacedInEngine("bet-2", "SBE-78"),
        PrizeAwarded("bet-1", 125_000),
        PrizeAwarded("bet-2", 4_000),
        PrizePaid("bet-2", "payout-9"),
    )
    log.groupBy { it.betId }.forEach { (id, events) -> log("  $id -> ${replay(events)}") }
    log("  state of bet-1 before the draw: ${replay(log.take(3))}")
    log("  winning bets not yet paid: ${awaitingPayout(log)}")
}

private fun SyncBetPlacement.Outcome.describe() =
    "${if (ok) "OK  " else "FAIL"} after ${elapsedMs} ms: $message"
