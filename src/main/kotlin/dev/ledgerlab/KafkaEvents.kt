package dev.ledgerlab

import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Profile
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.messaging.handler.annotation.Header
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.apache.kafka.common.TopicPartition
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.util.backoff.FixedBackOff
import org.springframework.stereotype.Component
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.transaction.annotation.Transactional
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Kafka handoff is at-least-once across the Kafka-send/database-ack boundary. Consumers dedupe by event ID. */
@Component
@Profile("kafka")
class KafkaEventPublisher(
    private val kafka: KafkaTemplate<String, String>,
    private val mapper: ObjectMapper,
    @Value("${'$'}{ledgerlab.kafka.topic:ledgerlab.events}") private val topic: String
) : EventPublisher {
    override fun publish(id: UUID, type: String, aggregateId: UUID, payload: String) {
        val envelope = mapper.writeValueAsString(mapOf("eventId" to id, "eventType" to type, "aggregateId" to aggregateId, "payload" to mapper.readTree(payload)))
        kafka.send(topic, aggregateId.toString(), envelope).get(10, TimeUnit.SECONDS)
    }
}

@Component
class EventConsumerService(private val db: JdbcTemplate, private val mapper: ObjectMapper) {
    @Transactional
    fun process(message: String): Boolean {
        val event = mapper.readTree(message)
        val eventId = UUID.fromString(event["eventId"].asText())
        val type = event["eventType"].asText()
        val aggregateId = UUID.fromString(event["aggregateId"].asText())
        val inserted = db.update("INSERT INTO consumed_event(consumer_name,event_id,event_type,aggregate_id) VALUES ('ledgerlab-audit',?,?,?) ON CONFLICT DO NOTHING", eventId, type, aggregateId)
        return inserted == 1
    }
}

@Configuration
@Profile("kafka")
class KafkaListenerFailurePolicy {
    @Bean fun kafkaErrorHandler(template: KafkaTemplate<String, String>) = DefaultErrorHandler(
        DeadLetterPublishingRecoverer(template) { record, _ -> TopicPartition(record.topic() + ".DLT", record.partition()) },
        FixedBackOff(1000L, 3L)
    )
}

@Component
@Profile("kafka")
class KafkaEventListener(private val consumer: EventConsumerService) {
    @KafkaListener(topics = ["${'$'}{ledgerlab.kafka.topic:ledgerlab.events}"], groupId = "${'$'}{ledgerlab.kafka.group-id:ledgerlab-ledger-audit}")
    fun onEvent(message: String) { consumer.process(message) }
}

@Component
@Profile("kafka")
class DeadLetterAuditListener(
    private val db: JdbcTemplate,
    @Value("${'$'}{ledgerlab.kafka.topic:ledgerlab.events}") private val topic: String
) {
    @KafkaListener(topics = ["${'$'}{ledgerlab.kafka.topic:ledgerlab.events}.DLT"], groupId = "${'$'}{ledgerlab.kafka.group-id:ledgerlab-ledger-audit}.dlt")
    fun onDeadLetter(message: String, @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) error: String?) {
        db.update("INSERT INTO dead_letter_event(id,original_topic,payload,error_message) VALUES (?,?,?,?)", UUID.randomUUID(), topic, message, error?.take(2000))
    }
}
