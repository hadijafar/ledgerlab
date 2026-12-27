package dev.ledgerlab

import org.slf4j.LoggerFactory
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

/** Replace this local logging adapter with Kafka or another transport without changing ledger writes. */
interface EventPublisher { fun publish(id: UUID, type: String, aggregateId: UUID, payload: String) }
@Component
@org.springframework.context.annotation.Profile("!kafka")
class LocalLoggingEventPublisher : EventPublisher {
    private val log = LoggerFactory.getLogger(javaClass)
    override fun publish(id: UUID, type: String, aggregateId: UUID, payload: String) {
        log.info("Local outbox handoff id={} type={} aggregateId={} payload={}", id, type, aggregateId, payload)
    }
}

@Component
class OutboxDispatcher(private val db: JdbcTemplate, private val publisher: EventPublisher) {
    @Scheduled(fixedDelayString = "${'$'}{OUTBOX_POLL_DELAY_MS:1000}")
    @Transactional
    fun dispatchBatch() {
        val events = db.query("SELECT id,event_type,aggregate_id,payload::text AS payload FROM outbox_event WHERE published_at IS NULL ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 50", { rs, _ ->
            EventRecord(rs.getObject("id", UUID::class.java), rs.getString("event_type"), rs.getObject("aggregate_id", UUID::class.java), rs.getString("payload"))
        })
        events.forEach { event ->
            try {
                publisher.publish(event.id, event.type, event.aggregateId, event.payload)
                db.update("UPDATE outbox_event SET published_at=now(),attempt_count=attempt_count+1,last_error=NULL WHERE id=?", event.id)
            } catch (e: Exception) {
                db.update("UPDATE outbox_event SET attempt_count=attempt_count+1,last_error=? WHERE id=?", (e.message ?: e.javaClass.simpleName).take(1000), event.id)
            }
        }
    }
    private data class EventRecord(val id: UUID, val type: String, val aggregateId: UUID, val payload: String)
}
