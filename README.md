# Norsk Tipping course: example code (Kotlin)

Runnable examples for Module 2 (events) and Module 5 (saga, outbox, idempotency). Plain Kotlin on the JVM, no frameworks and no broker to install: topics, Buypass and RG are in-memory fakes, and Module 5 uses in-memory H2 so the transactions are real.

Needs JDK 17 or later. The Gradle wrapper downloads everything else.

```
./gradlew test                                   # 20 tests, one per failure scenario
./gradlew :m2-events:run                         # all Module 2 scenarios
./gradlew :m2-events:run --args="sync"           # or one at a time
./gradlew :m5-transactions:run --args="naive-retry"
```

## Module 2: `m2-events` (package `nt.events`)

Betting places a lottery bet and has to tell My Games, Analysis and Notification (Ref arch §3c, step 7).

| Scenario | Shows |
|---|---|
| `sync` | Request/response to every listener. One listener down fails the purchase *after* the bet is in the engine. Latencies add up; availabilities multiply. |
| `events` | Publish one `BetPlaced` event instead. A consumer that is down just builds up lag and catches up later. |
| `thin` | Thin notification events (`BetPlacedNotification(betId)`) force consumers to call back, so the temporal coupling returns. |
| `replay` | A consumer rebuilds its read model from offset 0. |
| `sourcing` | Bet state as a fold over an immutable bet log, as in the reference architecture's bet log and Pottspill's OrderEvent table. |

`Topic.kt` is a small Kafka stand-in: keyed partitions, per-partition ordering, per-group offsets, at-least-once redelivery.

## Module 5: `m5-transactions` (package `nt.payment`)

Paymentv5's purchase flow (Payment §4): register RG, debit Buypass, log to MQ.

| Scenario | Shows |
|---|---|
| `naive-crash` | Today's in-memory compensation. A crash after RG registration leaves the RG ledger wrong forever. |
| `naive-timeout` | Debit and cancel both time out. Money taken, no bet, manual follow-up. |
| `naive-retry` | The response is lost and the app retries. Buypass's 409 stops a double debit, but the 409 is ambiguous, so RG gets reversed for a debit that happened. |
| `saga-crash` | The same flow as an explicit saga with persisted state. A recovery job finishes the purchase after the crash. |
| `saga-retry` | A timeout is recorded as "pending", not "failed". A retry with the same idempotency key asks Buypass what happened and completes without a second debit. |
| `saga-rejected` | Buypass rejects; the saga compensates RG. |
| `dual-write` | Commit, then publish. A crash in between loses the event silently. |
| `outbox` | The event is written in the same transaction as the state. A relay crash causes a duplicate delivery, which the consumer's inbox table absorbs. |

Every scenario ends with `Reconciliation.check`, which compares what Buypass took, what RG counted and (where relevant) whether a bet exists.

Simplifications, to confirm with NT in discovery: the Buypass status lookup by reference is assumed; RG registration and reversal are treated as idempotent per reference; the naive flow's "reverse RG after a successful cancel" is inferred from the doc.

## Files

```
m2-events/src/main/kotlin/nt/events/
  Topic.kt            in-memory partitioned topic + consumer groups
  Domain.kt           Bet, GameEngine, flaky downstream services, virtual clock
  SyncPlacement.kt    version 1: request/response
  EventPlacement.kt   version 2: events (fat and thin), My Games projection
  EventSourcing.kt    bet log and replay
  Main.kt             scenarios
m5-transactions/src/main/kotlin/nt/payment/
  Fakes.kt            Buypass, RG, broker, crash injection
  NaivePurchase.kt    Paymentv5 today
  PurchaseSaga.kt     orchestrated saga with persisted state and idempotency key
  Outbox.kt           outbox table, relay, inbox, and the dual-write bug
  Reconciliation.kt   the safety net
  Db.kt               JDBC helpers over H2
  Main.kt             scenarios
```
