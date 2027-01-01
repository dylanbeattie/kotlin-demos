package nt.events

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class EventsTest {

    @Test
    fun `sync placement fails the purchase when any listener is down, after the bet is in the engine`() {
        val clock = VirtualClock()
        val engine = GameEngine()
        val notification = FlakyService("notification", 80, clock).apply { down = true }
        val placement = SyncBetPlacement(engine, listOf(FlakyService("my-games", 120, clock), notification), clock)

        val outcome = placement.place(newBet("cust-1"))

        assertFalse(outcome.ok)
        assertEquals(1, engine.placed.size)
        assertEquals(120 + FlakyService.TIMEOUT_MS, outcome.elapsedMs)
    }

    @Test
    fun `event placement succeeds while a consumer is down, and the consumer catches up later`() {
        val clock = VirtualClock()
        val topic = Topic<BetEvent>("bets")
        val placement = EventBetPlacement(GameEngine(), topic, clock)
        val received = mutableListOf<String>()
        val consumer = Consumer(topic, "notification") { received += it.key }.apply { available = false }

        repeat(3) { assertTrue(placement.place(newBet("cust-$it")).ok) }
        assertEquals(3, topic.lag("notification"))

        consumer.available = true
        consumer.drain()
        assertEquals(0, topic.lag("notification"))
        assertEquals(3, received.size)
    }

    @Test
    fun `a failing record is redelivered and does not block other partitions`() {
        val topic = Topic<String>("t", partitionCount = 2)
        val keys = generateSequence(0) { it + 1 }.map { "k$it" }
        val bad = keys.first { topic.partitionFor(it) == 0 }
        val good = keys.first { topic.partitionFor(it) == 1 }
        topic.publish(bad, "poison")
        topic.publish(good, "fine")

        var failing = true
        val handled = mutableListOf<String>()
        val consumer = Consumer(topic, "g") {
            if (it.value == "poison" && failing) error("boom")
            handled += it.value
        }

        consumer.drain()
        assertEquals(listOf("fine"), handled)
        failing = false
        consumer.drain()
        assertEquals(listOf("fine", "poison"), handled)
    }

    @Test
    fun `the same customer's events stay in order`() {
        val topic = Topic<Int>("t", partitionCount = 4)
        (1..20).forEach { topic.publish("cust-${it % 3}", it) }
        val seen = mutableMapOf<String, MutableList<Int>>()
        Consumer(topic, "g") { seen.getOrPut(it.key) { mutableListOf() } += it.value }.drain()
        seen.values.forEach { assertEquals(it.sorted(), it) }
    }

    @Test
    fun `projection handles duplicate delivery`() {
        val topic = Topic<BetEvent>("bets")
        val placement = EventBetPlacement(GameEngine(), topic, VirtualClock())
        placement.place(newBet("cust-1"))
        val view = MyGamesProjection()
        val consumer = Consumer(topic, "my-games", view::handle)
        consumer.drain()
        topic.resetToEarliest("my-games")
        consumer.drain()
        assertEquals(1, view.betsByCustomer.getValue("cust-1").size)
    }

    @Test
    fun `bet state is a fold over the bet log`() {
        val log = listOf(
            BetCreated("b", "c", 500), PaymentTaken("b", "p"), PlacedInEngine("b", "e"), PrizeAwarded("b", 100),
        )
        assertEquals(BetStatus.WON, replay(log)!!.status)
        assertEquals(BetStatus.PLACED, replay(log.take(3))!!.status)
        assertEquals(listOf("b"), awaitingPayout(log))
    }
}
