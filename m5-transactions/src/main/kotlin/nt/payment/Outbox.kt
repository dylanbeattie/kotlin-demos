package nt.payment

import java.sql.Connection
import java.sql.SQLIntegrityConstraintViolationException
import java.util.UUID

/**
 * Transactional outbox: the event is a row in the same database as the state change,
 * written in the same transaction. Either both happen or neither does.
 *
 * A separate relay publishes outbox rows to the broker and marks them sent. If it dies
 * between publishing and marking, the row is published again on the next run: the outbox
 * gives you at-least-once delivery, never exactly-once. Consumers deal with that ([Inbox]).
 *
 * In production the relay is often change data capture rather than polling (Debezium on
 * the database log, or a DynamoDB stream, as in Pottspill's OrderEvent table).
 */
object Outbox {
    fun createTable(db: Db) = db.exec(
        """create table if not exists outbox (
             seq bigint auto_increment primary key, message_id varchar unique,
             topic varchar, msg_key varchar, payload varchar, published boolean default false)"""
    )

    fun add(c: Connection, topic: String, key: String, payload: String) {
        c.exec(
            "insert into outbox (message_id, topic, msg_key, payload) values (?, ?, ?, ?)",
            UUID.randomUUID().toString(), topic, key, payload,
        )
    }

    fun pending(db: Db): Int = db.query("select count(*) from outbox where not published") { it.getInt(1) }.single()
}

class OutboxRelay(private val db: Db, private val broker: FakeBroker, private val crash: Crashpoints = Crashpoints()) {
    /** One polling pass. Returns how many messages were published. */
    fun publishPending(): Int {
        val rows = db.query("select message_id, topic, msg_key, payload from outbox where not published order by seq") {
            FakeBroker.Message(it.getString(1), it.getString(2), it.getString(3), it.getString(4))
        }
        for (m in rows) {
            broker.publish(m)
            crash.hit("after-publish")   // published, but not yet marked
            db.exec("update outbox set published = true where message_id = ?", m.id)
        }
        return rows.size
    }
}

/**
 * The consuming side of idempotency: record each message id in the consumer's own database,
 * in the same transaction as the effect. A redelivered message hits the unique key and is skipped.
 */
class Inbox(private val db: Db, private val name: String) {
    init {
        db.exec("create table if not exists inbox_$name (message_id varchar primary key)")
    }

    /** Returns false if the message had already been processed. */
    fun process(m: FakeBroker.Message, effect: (Connection) -> Unit): Boolean =
        try {
            db.tx { c ->
                c.exec("insert into inbox_$name values (?)", m.id)
                effect(c)
            }
            true
        } catch (e: SQLIntegrityConstraintViolationException) {
            false
        }
}

/**
 * The bug the outbox exists to fix: commit to the database, *then* publish.
 * A crash between the two leaves the state changed and the event lost, silently.
 */
class DualWrite(private val db: Db, private val broker: FakeBroker, private val crash: Crashpoints = Crashpoints()) {
    init {
        db.exec("create table if not exists completed_purchase (id varchar primary key)")
    }

    fun complete(purchaseId: String) {
        db.exec("insert into completed_purchase values (?)", purchaseId)
        crash.hit("between-commit-and-publish")
        broker.publish(FakeBroker.Message(UUID.randomUUID().toString(), "nt.payment.purchase-completed", purchaseId, purchaseId))
    }
}
