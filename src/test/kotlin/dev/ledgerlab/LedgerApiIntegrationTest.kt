package dev.ledgerlab

import com.fasterxml.jackson.databind.ObjectMapper
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.post
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

@Testcontainers
@SpringBootTest(properties = ["OUTBOX_POLL_DELAY_MS=60000"])
@ActiveProfiles("kafka")
@AutoConfigureMockMvc
class LedgerApiIntegrationTest {
    @Autowired lateinit var mvc: MockMvc
    @Autowired lateinit var db: JdbcTemplate
    @Autowired lateinit var mapper: ObjectMapper
    @Autowired lateinit var eventConsumer: EventConsumerService
    @Autowired lateinit var dispatcher: OutboxDispatcher
    @Autowired lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Test fun `transfer is balanced and idempotent`() {
        val key = UUID.randomUUID().toString()
        val request = """{"sourceAccountId":"$SOURCE","destinationAccountId":"$DEST","amountMinor":1234,"currency":"CAD"}"""
        val first = mvc.post("/api/transfers") { header("Idempotency-Key", key); contentType = MediaType.APPLICATION_JSON; content = request }
            .andExpect { status { isOk() } }.andReturn().response.contentAsString
        val id = mapper.readTree(first)["id"].asText()
        val second = mvc.post("/api/transfers") { header("Idempotency-Key", key); contentType = MediaType.APPLICATION_JSON; content = request }
            .andExpect { status { isOk() } }.andReturn().response.contentAsString
        assertEquals(id, mapper.readTree(second)["id"].asText())
        assertEquals(1, db.queryForObject("SELECT count(*) FROM transfer WHERE id=?", Int::class.java, UUID.fromString(id)))
        val totals = db.queryForMap("SELECT SUM(CASE WHEN entry_side='DEBIT' THEN amount_minor ELSE 0 END) AS debit, SUM(CASE WHEN entry_side='CREDIT' THEN amount_minor ELSE 0 END) AS credit FROM journal_entry WHERE journal_transaction_id IN (SELECT id FROM journal_transaction WHERE transfer_id=?)", UUID.fromString(id))
        assertEquals(1234L, (totals["debit"] as Number).toLong())
        assertEquals(1234L, (totals["credit"] as Number).toLong())
        assertEquals(1, db.queryForObject("SELECT count(*) FROM outbox_event WHERE aggregate_id=?", Int::class.java, UUID.fromString(id)))
    }

    @Test fun `insufficient transfer does not leave partial records`() {
        val key = UUID.randomUUID().toString()
        val before = db.queryForObject("SELECT count(*) FROM transfer", Int::class.java)
        val body = """{"sourceAccountId":"$SOURCE","destinationAccountId":"$DEST","amountMinor":99999999,"currency":"CAD"}"""
        mvc.post("/api/transfers") { header("Idempotency-Key", key); contentType = MediaType.APPLICATION_JSON; content = body }
            .andExpect { status { isConflict() } }
        assertEquals(before, db.queryForObject("SELECT count(*) FROM transfer", Int::class.java))
        assertEquals(0, db.queryForObject("SELECT count(*) FROM idempotency_record WHERE idempotency_key=?", Int::class.java, key))
    }

    @Test fun `concurrent same-key requests return one original transfer`() {
        val pool = Executors.newFixedThreadPool(2)
        val key = "same-key-${UUID.randomUUID()}"
        val body = """{"sourceAccountId":"$SOURCE","destinationAccountId":"$DEST","amountMinor":321,"currency":"CAD"}"""
        try {
            val gate = java.util.concurrent.CountDownLatch(1)
            val jobs = (1..2).map { Callable {
                gate.await()
                mvc.post("/api/transfers") { header("Idempotency-Key", key); contentType = MediaType.APPLICATION_JSON; content = body }.andReturn().response
            } }
            val futures = jobs.map { pool.submit(it) }; gate.countDown()
            val responses = futures.map { it.get() }
            assertTrue(responses.all { it.status == 200 })
            val ids = responses.map { mapper.readTree(it.contentAsString)["id"].asText() }.toSet()
            assertEquals(1, ids.size)
            assertEquals(1, db.queryForObject("SELECT count(*) FROM idempotency_record WHERE idempotency_key=?", Int::class.java, key))
        } finally { pool.shutdownNow() }
    }

    @Test fun `concurrent transfers cannot overspend source account`() {
        val pool = Executors.newFixedThreadPool(2)
        try {
            val barrier = java.util.concurrent.CountDownLatch(1)
            val requests = (1..2).map { index -> Callable {
                barrier.await()
                mvc.post("/api/transfers") {
                    header("Idempotency-Key", "concurrent-${UUID.randomUUID()}-$index")
                    contentType = MediaType.APPLICATION_JSON
                    content = """{"sourceAccountId":"$SOURCE","destinationAccountId":"$DEST","amountMinor":150000,"currency":"CAD"}"""
                }.andReturn().response.status
            } }
            val futures = requests.map { pool.submit(it) }
            barrier.countDown()
            val statuses = futures.map { it.get() }.sorted()
            assertEquals(listOf(200, 409), statuses)
            assertTrue(db.queryForObject("SELECT balance_minor FROM account WHERE id=?", Long::class.java, SOURCE)!! >= 0L)
        } finally { pool.shutdownNow() }
    }

    @Test fun `outbox retries after failure and survives dispatcher restart`() {
        val eventId = UUID.randomUUID()
        val aggregateId = UUID.randomUUID()
        db.update("INSERT INTO outbox_event(id,event_type,aggregate_id,payload) VALUES (?, 'TEST_EVENT', ?, '{\"test\":true}'::jsonb)", eventId, aggregateId)
        val failing = object : EventPublisher {
            override fun publish(id: UUID, type: String, aggregateId: UUID, payload: String) { throw IllegalStateException("broker unavailable") }
        }
        OutboxDispatcher(db, failing).dispatchBatch()
        val failed = db.queryForMap("SELECT published_at,attempt_count,last_error FROM outbox_event WHERE id=?", eventId)
        assertNull(failed["published_at"])
        assertEquals(1, (failed["attempt_count"] as Number).toInt())
        assertEquals("broker unavailable", failed["last_error"])

        val succeeding = object : EventPublisher {
            override fun publish(id: UUID, type: String, aggregateId: UUID, payload: String) { }
        }
        OutboxDispatcher(db, succeeding).dispatchBatch()
        val retried = db.queryForMap("SELECT published_at,attempt_count,last_error FROM outbox_event WHERE id=?", eventId)
        assertNotNull(retried["published_at"])
        assertEquals(2, (retried["attempt_count"] as Number).toInt())
        assertNull(retried["last_error"])
    }

    @Test fun `kafka outbox delivery reaches idempotent consumer`() {
        val body = """{"sourceAccountId":"$SOURCE","destinationAccountId":"$DEST","amountMinor":222,"currency":"CAD"}"""
        val response = mvc.post("/api/transfers") { header("Idempotency-Key", "kafka-${UUID.randomUUID()}"); contentType = MediaType.APPLICATION_JSON; content = body }.andReturn().response
        assertEquals(200, response.status)
        val transferId = UUID.fromString(mapper.readTree(response.contentAsString)["id"].asText())
        val eventId = db.queryForObject("SELECT id FROM outbox_event WHERE aggregate_id=?", UUID::class.java, transferId)!!
        dispatcher.dispatchBatch()
        val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline && db.queryForObject("SELECT count(*) FROM consumed_event WHERE event_id=?", Int::class.java, eventId) == 0) Thread.sleep(100)
        assertEquals(1, db.queryForObject("SELECT count(*) FROM consumed_event WHERE event_id=?", Int::class.java, eventId))
        assertNotNull(db.queryForObject("SELECT published_at FROM outbox_event WHERE id=?", java.sql.Timestamp::class.java, eventId))
    }

    @Test fun `invalid kafka event is routed to inspectable dead-letter record`() {
        kafkaTemplate.send("ledgerlab.events", "bad-event", "not-json").get(5, java.util.concurrent.TimeUnit.SECONDS)
        val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15)
        var count = 0
        while (System.nanoTime() < deadline && count == 0) {
            count = db.queryForObject("SELECT count(*) FROM dead_letter_event WHERE original_topic='ledgerlab.events'", Int::class.java) ?: 0
            if (count == 0) Thread.sleep(200)
        }
        assertEquals(1, count)
        assertTrue(db.queryForObject("SELECT error_message FROM dead_letter_event WHERE original_topic='ledgerlab.events'", String::class.java)!!.isNotBlank())
    }

    @Test fun `consumer deduplicates repeated event delivery`() {
        val eventId = UUID.randomUUID()
        val aggregateId = UUID.randomUUID()
        val message = mapper.writeValueAsString(mapOf("eventId" to eventId, "eventType" to "TRANSFER_POSTED", "aggregateId" to aggregateId, "payload" to mapOf("transferId" to aggregateId)))
        assertTrue(eventConsumer.process(message))
        assertFalse(eventConsumer.process(message))
        assertEquals(1, db.queryForObject("SELECT count(*) FROM consumed_event WHERE consumer_name='ledgerlab-audit' AND event_id=?", Int::class.java, eventId))
    }

    @Test fun `reconciliation reports a projection discrepancy`() {
        val original = db.queryForObject("SELECT balance_minor FROM account WHERE id=?", Long::class.java, SOURCE)!!
        try {
            db.update("UPDATE account SET balance_minor=balance_minor+17 WHERE id=?", SOURCE)
            val response = mvc.post("/api/accounts/$SOURCE/reconciliation").andExpect { status { isOk() } }.andReturn().response.contentAsString
            val json = mapper.readTree(response)
            assertEquals("DISCREPANCY", json["status"].asText())
            assertEquals(-17L, json["differenceMinor"].asLong())
        } finally { db.update("UPDATE account SET balance_minor=? WHERE id=?", original, SOURCE) }
    }

    @Test fun `changed payload conflicts and reversal preserves original entries`() {
        val key = UUID.randomUUID().toString()
        val body = """{"sourceAccountId":"$SOURCE","destinationAccountId":"$DEST","amountMinor":700,"currency":"CAD"}"""
        val response = mvc.post("/api/transfers") { header("Idempotency-Key", key); contentType = MediaType.APPLICATION_JSON; content = body }.andReturn().response
        assertEquals(200, response.status)
        val id = UUID.fromString(mapper.readTree(response.contentAsString)["id"].asText())
        val originalEntries = db.queryForObject("SELECT count(*) FROM journal_entry WHERE journal_transaction_id=(SELECT id FROM journal_transaction WHERE transfer_id=?)", Int::class.java, id)
        val changed = body.replace("700", "701")
        mvc.post("/api/transfers") { header("Idempotency-Key", key); contentType = MediaType.APPLICATION_JSON; content = changed }
            .andExpect { status { isConflict() } }
        val reversal = mvc.post("/api/transfers/$id/reverse").andExpect { status { isOk() } }.andReturn().response
        assertNotNull(mapper.readTree(reversal.contentAsString)["id"])
        assertEquals(originalEntries, db.queryForObject("SELECT count(*) FROM journal_entry WHERE journal_transaction_id=(SELECT id FROM journal_transaction WHERE transfer_id=?)", Int::class.java, id))
        mvc.post("/api/transfers/$id/reverse").andExpect { status { isConflict() } }
    }

    companion object {
        private val SOURCE = UUID.fromString("10000000-0000-0000-0000-000000000001")
        private val DEST = UUID.fromString("10000000-0000-0000-0000-000000000002")
        @Container @JvmStatic val postgres = PostgreSQLContainer<Nothing>("postgres:16-alpine").apply {
            withDatabaseName("ledgerlab"); withUsername("ledgerlab"); withPassword("ledgerlab")
        }
        @Container @JvmStatic val kafka = KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
        @JvmStatic @DynamicPropertySource fun properties(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers)
        }
    }
}
