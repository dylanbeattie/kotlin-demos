package nt.events

import kotlin.math.absoluteValue

/**
 * A tiny in-memory stand-in for a Kafka topic, so the demo runs on a laptop with no broker.
 *
 * It keeps the properties that matter for the design discussion:
 *  - the log is append-only and records are never removed when consumed;
 *  - a record's key picks its partition, and ordering is only guaranteed *within* a partition;
 *  - each consumer group has its own committed offset per partition, so a slow or broken
 *    consumer falls behind without affecting the producer or any other group;
 *  - a new group (or a reset group) can replay the whole history from offset 0.
 */
class Topic<T>(val name: String, partitionCount: Int = 3) {

    data class Record<T>(
        val partition: Int,
        val offset: Long,
        val key: String,
        val headers: Map<String, String>,
        val value: T,
    )

    private val partitions = List(partitionCount) { mutableListOf<Record<T>>() }
    private val committed = mutableMapOf<String, LongArray>()

    fun partitionFor(key: String) = key.hashCode().absoluteValue % partitions.size

    @Synchronized
    fun publish(key: String, value: T, headers: Map<String, String> = emptyMap()): Record<T> {
        val p = partitionFor(key)
        val record = Record(p, partitions[p].size.toLong(), key, headers, value)
        partitions[p] += record
        return record
    }

    /** Records this group hasn't committed yet, at most [max] per partition. */
    @Synchronized
    fun poll(group: String, max: Int = 100): List<Record<T>> {
        val offsets = committed.getOrPut(group) { LongArray(partitions.size) }
        return partitions.flatMapIndexed { p, log -> log.drop(offsets[p].toInt()).take(max) }
    }

    /** Commit after processing: if the consumer crashes before this, it sees the record again. */
    @Synchronized
    fun commit(group: String, record: Record<T>) {
        val offsets = committed.getOrPut(group) { LongArray(partitions.size) }
        offsets[record.partition] = maxOf(offsets[record.partition], record.offset + 1)
    }

    @Synchronized
    fun lag(group: String): Long {
        val offsets = committed[group] ?: LongArray(partitions.size)
        return partitions.indices.sumOf { partitions[it].size - offsets[it] }
    }

    @Synchronized
    fun resetToEarliest(group: String) {
        committed[group] = LongArray(partitions.size)
    }
}

/**
 * A consumer group: poll, handle, commit. If [handler] throws, the offset is not committed
 * and the same record is redelivered on the next poll (at-least-once delivery).
 */
class Consumer<T>(
    private val topic: Topic<T>,
    val group: String,
    private val handler: (Topic.Record<T>) -> Unit,
) {
    var available = true

    /** Returns how many records were processed. */
    fun drain(): Int {
        if (!available) return 0
        var processed = 0
        val blocked = mutableSetOf<Int>()
        for (record in topic.poll(group)) {
            if (record.partition in blocked) continue
            try {
                handler(record)
            } catch (e: Exception) {
                log("  [$group] failed on ${record.key} (p${record.partition}/${record.offset}): ${e.message}; will retry")
                // Skip the rest of this partition so ordering within it is kept. Other partitions carry on.
                blocked += record.partition
                continue
            }
            topic.commit(group, record)
            processed++
        }
        return processed
    }
}

fun log(message: String) = println(message)
