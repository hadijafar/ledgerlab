package dev.ledgerlab

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.transaction.annotation.Transactional
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.scheduling.annotation.Scheduled
import org.slf4j.LoggerFactory
import org.springframework.web.bind.annotation.*
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.ResponseStatus
import java.security.MessageDigest
import java.util.UUID

@SpringBootApplication
@EnableScheduling
class LedgerLabApplication
fun main(args: Array<String>) { runApplication<LedgerLabApplication>(*args) }

@RestControllerAdvice
class Errors {
    @ExceptionHandler(LedgerError::class)
    fun handle(e: LedgerError) = org.springframework.http.ResponseEntity.status(e.status).body(mapOf("code" to e.code, "message" to e.message))
}
class LedgerError(val code: String, override val message: String, val status: HttpStatus = HttpStatus.BAD_REQUEST) : RuntimeException(message)
data class TransferRequest(val sourceAccountId: UUID, val destinationAccountId: UUID, val amountMinor: Long, val currency: String = "CAD")
data class TransferResult(val id: UUID, val journalTransactionId: UUID, val sourceAccountId: UUID, val destinationAccountId: UUID, val amountMinor: Long, val currency: String, val status: String, val reversalOfTransferId: UUID? = null)

@RestController
@RequestMapping("/api")
class LedgerApi(private val db: JdbcTemplate) {
    private val demoUser = UUID.fromString("00000000-0000-0000-0000-000000000001")

    @GetMapping("/accounts") fun accounts() = db.query("SELECT id, name, currency, status, balance_minor AS balanceMinor FROM account WHERE owner_id=? AND account_type='CUSTOMER' ORDER BY name", { rs, _ -> mapOf("id" to rs.getObject("id"), "name" to rs.getString("name"), "currency" to rs.getString("currency").trim(), "status" to rs.getString("status"), "balanceMinor" to rs.getLong("balanceMinor")) }, demoUser)

    @GetMapping("/accounts/{id}/transactions") fun transactions(@PathVariable id: UUID): List<Map<String, Any?>> {
        if (account(id).first != demoUser) throw LedgerError("ACCOUNT_NOT_FOUND", "Account not found.", HttpStatus.NOT_FOUND)
        return db.query("SELECT t.id, jt.id AS journal_id, t.source_account_id, t.destination_account_id, t.amount_minor, t.currency, t.status, t.reversal_of_transfer_id, t.created_at FROM transfer t JOIN journal_transaction jt ON jt.transfer_id=t.id WHERE t.source_account_id=? OR t.destination_account_id=? ORDER BY t.created_at DESC", { rs, _ -> mapOf("id" to rs.getObject("id"), "journalTransactionId" to rs.getObject("journal_id"), "sourceAccountId" to rs.getObject("source_account_id"), "destinationAccountId" to rs.getObject("destination_account_id"), "amountMinor" to rs.getLong("amount_minor"), "currency" to rs.getString("currency").trim(), "status" to rs.getString("status"), "reversalOfTransferId" to rs.getObject("reversal_of_transfer_id"), "createdAt" to rs.getTimestamp("created_at").toInstant()) }, id, id)
    }

    @GetMapping("/transfers/{id}") fun transfer(@PathVariable id: UUID): TransferResult = result(id)
    @GetMapping("/outbox") fun outbox() = db.query("SELECT id,event_type,aggregate_id,created_at,published_at,attempt_count,last_error FROM outbox_event ORDER BY created_at DESC LIMIT 100", { rs, _ -> mapOf("id" to rs.getObject("id"), "eventType" to rs.getString("event_type"), "aggregateId" to rs.getObject("aggregate_id"), "createdAt" to rs.getTimestamp("created_at").toInstant(), "publishedAt" to rs.getTimestamp("published_at")?.toInstant(), "attemptCount" to rs.getInt("attempt_count"), "lastError" to rs.getString("last_error")) })
    @GetMapping("/events/processed") fun processedEvents() = db.query("SELECT consumer_name,event_id,event_type,aggregate_id,processed_at FROM consumed_event ORDER BY processed_at DESC LIMIT 100", { rs, _ -> mapOf("consumerName" to rs.getString("consumer_name"), "eventId" to rs.getObject("event_id"), "eventType" to rs.getString("event_type"), "aggregateId" to rs.getObject("aggregate_id"), "processedAt" to rs.getTimestamp("processed_at").toInstant()) })
    @GetMapping("/events/dead-letter") fun deadLetters() = db.query("SELECT id,original_topic,error_message,received_at FROM dead_letter_event ORDER BY received_at DESC LIMIT 100", { rs, _ -> mapOf("id" to rs.getObject("id"), "originalTopic" to rs.getString("original_topic"), "errorMessage" to rs.getString("error_message"), "receivedAt" to rs.getTimestamp("received_at").toInstant()) })
    @GetMapping("/journal-transactions/{id}") fun journal(@PathVariable id: UUID) = db.query("SELECT jt.id AS journal_id, jt.transaction_type, je.account_id, je.entry_side, je.amount_minor, je.currency FROM journal_transaction jt JOIN journal_entry je ON je.journal_transaction_id=jt.id WHERE jt.id=? ORDER BY je.entry_side", { rs, _ -> mapOf("journalTransactionId" to rs.getObject("journal_id"), "type" to rs.getString("transaction_type"), "accountId" to rs.getObject("account_id"), "side" to rs.getString("entry_side"), "amountMinor" to rs.getLong("amount_minor"), "currency" to rs.getString("currency").trim()) }, id)

    @PostMapping("/transfers") @Transactional
    fun create(@RequestHeader("Idempotency-Key", required = false) key: String?, @RequestBody req: TransferRequest): TransferResult {
        if (key.isNullOrBlank() || key.length > 128) throw LedgerError("INVALID_IDEMPOTENCY_KEY", "Provide an Idempotency-Key of 1–128 characters.")
        validate(req)
        val fingerprint = sha256("${req.sourceAccountId}:${req.destinationAccountId}:${req.amountMinor}:${req.currency}")
        db.update("INSERT INTO idempotency_record(scope,idempotency_key,request_fingerprint) VALUES (?,?,?) ON CONFLICT DO NOTHING", demoUser, key, fingerprint)
        val saved = db.queryForMap("SELECT request_fingerprint, transfer_id FROM idempotency_record WHERE scope=? AND idempotency_key=? FOR UPDATE", demoUser, key)
        if (saved["request_fingerprint"] != fingerprint) throw LedgerError("IDEMPOTENCY_KEY_CONFLICT", "This key was already used for a different request.", HttpStatus.CONFLICT)
        (saved["transfer_id"] as? UUID)?.let { return result(it) }
        val ids = listOf(req.sourceAccountId, req.destinationAccountId).sortedBy(UUID::toString)
        ids.forEach { lockAccount(it) }
        val source = account(req.sourceAccountId); val dest = account(req.destinationAccountId)
        if (source.first != demoUser || dest.first != demoUser) throw LedgerError("ACCOUNT_NOT_OWNED", "Both accounts must belong to the demo user.", HttpStatus.FORBIDDEN)
        if (source.second != "OPEN" || dest.second != "OPEN") throw LedgerError("ACCOUNT_CLOSED", "Both accounts must be open.", HttpStatus.CONFLICT)
        if (source.third < req.amountMinor) throw LedgerError("INSUFFICIENT_FUNDS", "Source account has insufficient funds.", HttpStatus.CONFLICT)
        val id = UUID.randomUUID(); val journalId = UUID.randomUUID()
        db.update("INSERT INTO transfer(id,source_account_id,destination_account_id,amount_minor,currency,status) VALUES (?,?,?,?,?,'POSTED')", id, req.sourceAccountId, req.destinationAccountId, req.amountMinor, req.currency)
        db.update("INSERT INTO journal_transaction(id,transfer_id,transaction_type) VALUES (?,?,'TRANSFER')", journalId, id)
        entry(journalId, req.sourceAccountId, "DEBIT", req.amountMinor); entry(journalId, req.destinationAccountId, "CREDIT", req.amountMinor)
        db.update("UPDATE account SET balance_minor=balance_minor-? WHERE id=?", req.amountMinor, req.sourceAccountId)
        db.update("UPDATE account SET balance_minor=balance_minor+? WHERE id=?", req.amountMinor, req.destinationAccountId)
        event("TRANSFER_POSTED", id, "{\"transferId\":\"$id\"}")
        db.update("UPDATE idempotency_record SET transfer_id=? WHERE scope=? AND idempotency_key=?", id, demoUser, key)
        return result(id)
    }

    @PostMapping("/transfers/{id}/reverse") @Transactional
    fun reverse(@PathVariable id: UUID): TransferResult {
        val original = db.query("SELECT source_account_id,destination_account_id,amount_minor,currency,status FROM transfer WHERE id=? FOR UPDATE", { r, _ -> arrayOf(r.getObject(1, UUID::class.java), r.getObject(2, UUID::class.java), r.getLong(3), r.getString(4).trim(), r.getString(5)) }, id).firstOrNull() ?: throw LedgerError("TRANSFER_NOT_FOUND", "Transfer not found.", HttpStatus.NOT_FOUND)
        if (original[4] != "POSTED") throw LedgerError("TRANSFER_ALREADY_REVERSED", "Transfer is not eligible for reversal.", HttpStatus.CONFLICT)
        val src = original[0] as UUID; val dest = original[1] as UUID; val amount = original[2] as Long
        listOf(src,dest).sortedBy(UUID::toString).forEach { lockAccount(it) }
        val destBalance = account(dest).third
        if (destBalance < amount) throw LedgerError("INSUFFICIENT_FUNDS", "Reversal would make the destination balance negative.", HttpStatus.CONFLICT)
        val rid = UUID.randomUUID(); val jid = UUID.randomUUID()
        db.update("INSERT INTO transfer(id,source_account_id,destination_account_id,amount_minor,currency,status,reversal_of_transfer_id) VALUES (?,?,?,?,?,'POSTED',?)", rid, dest, src, amount, original[3], id)
        db.update("UPDATE transfer SET status='REVERSED' WHERE id=?", id)
        db.update("INSERT INTO journal_transaction(id,transfer_id,transaction_type,reversal_of_id) VALUES (?,?,'REVERSAL',(SELECT id FROM journal_transaction WHERE transfer_id=?))", jid, rid, id)
        entry(jid, dest, "DEBIT", amount); entry(jid, src, "CREDIT", amount)
        db.update("UPDATE account SET balance_minor=balance_minor-? WHERE id=?", amount, dest)
        db.update("UPDATE account SET balance_minor=balance_minor+? WHERE id=?", amount, src)
        event("TRANSFER_REVERSED", rid, "{\"transferId\":\"$rid\",\"reversalOf\":\"$id\"}")
        return result(rid)
    }

    @PostMapping("/accounts/{id}/reconciliation") @Transactional
    fun reconcile(@PathVariable id: UUID): Map<String, Any> {
        val a = account(id); if (a.first != demoUser) throw LedgerError("ACCOUNT_NOT_OWNED", "Account not found.", HttpStatus.NOT_FOUND)
        val net = db.queryForObject("SELECT COALESCE(SUM(CASE WHEN je.account_id=? AND je.entry_side='CREDIT' THEN je.amount_minor WHEN je.account_id=? AND je.entry_side='DEBIT' THEN -je.amount_minor ELSE 0 END),0) FROM journal_entry je JOIN journal_transaction jt ON jt.id=je.journal_transaction_id", Long::class.java, id, id) ?: 0L
        val expected = net; val difference = expected - a.third; val run=UUID.randomUUID()
        db.update("INSERT INTO reconciliation_run(id,account_id,status,expected_balance_minor,actual_balance_minor,difference_minor) VALUES (?,?,?,?,?,?)", run,id,if(difference==0L) "MATCHED" else "DISCREPANCY",expected,a.third,difference)
        return mapOf("id" to run,"accountId" to id,"status" to if(difference==0L) "MATCHED" else "DISCREPANCY","expectedBalanceMinor" to expected,"actualBalanceMinor" to a.third,"differenceMinor" to difference)
    }

    private fun validate(r: TransferRequest) { if (r.amountMinor <= 0) throw LedgerError("INVALID_AMOUNT", "Amount must be positive."); if(r.currency != "CAD") throw LedgerError("CURRENCY_MISMATCH", "Only CAD is supported."); if(r.sourceAccountId==r.destinationAccountId) throw LedgerError("INVALID_TRANSFER", "Source and destination must differ.") }
    private fun lockAccount(id: UUID) { db.query("SELECT id FROM account WHERE id=? FOR UPDATE", { r, _ -> r.getObject(1) }, id).firstOrNull() ?: throw LedgerError("ACCOUNT_NOT_FOUND", "Account not found.", HttpStatus.NOT_FOUND) }
    private fun account(id: UUID): Triple<UUID,String,Long> = db.query("SELECT owner_id,status,balance_minor FROM account WHERE id=?", { r,_ -> Triple(r.getObject(1,UUID::class.java),r.getString(2),r.getLong(3)) }, id).firstOrNull() ?: throw LedgerError("ACCOUNT_NOT_FOUND", "Account not found.", HttpStatus.NOT_FOUND)
    private fun entry(j: UUID,a: UUID,side:String,amount:Long) { db.update("INSERT INTO journal_entry(id,journal_transaction_id,account_id,entry_side,amount_minor,currency) VALUES (?,?,?,?,?,'CAD')",UUID.randomUUID(),j,a,side,amount) }
    private fun event(type:String,id:UUID,payload:String) { db.update("INSERT INTO outbox_event(id,event_type,aggregate_id,payload) VALUES (?,?,?,?::jsonb)",UUID.randomUUID(),type,id,payload) }
    private fun result(id: UUID): TransferResult = db.query("SELECT t.id,jt.id AS journal_id,t.source_account_id,t.destination_account_id,t.amount_minor,t.currency,t.status,t.reversal_of_transfer_id FROM transfer t JOIN journal_transaction jt ON jt.transfer_id=t.id WHERE t.id=?", {r,_ -> TransferResult(r.getObject(1,UUID::class.java),r.getObject("journal_id",UUID::class.java),r.getObject(3,UUID::class.java),r.getObject(4,UUID::class.java),r.getLong(5),r.getString(6).trim(),r.getString(7),r.getObject(8,UUID::class.java))}, id).first()
    private fun sha256(s:String)=MessageDigest.getInstance("SHA-256").digest(s.toByteArray()).joinToString(""){"%02x".format(it)}
}
