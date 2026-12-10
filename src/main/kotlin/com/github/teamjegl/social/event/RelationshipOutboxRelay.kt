package com.github.teamjegl.social.event

import org.apache.kafka.clients.producer.ProducerRecord
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.KafkaException
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionSynchronizationManager
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

internal const val RELATIONSHIP_TOPIC = "social.relationship.events"

@Component
@ConditionalOnProperty("social.kafka.enabled", havingValue = "true", matchIfMissing = true)
class RelationshipOutboxRelay(
    private val jdbc: JdbcClient,
    private val kafka: KafkaTemplate<String, String>,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${social.kafka.relay-delay-ms:250}")
    fun publish() {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "Relationship outbox dispatch requires autocommit JDBC statements"
        }
        val token = UUID.randomUUID()
        val sendDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SEND_WINDOW_SECONDS)
        val sends = claimBatch(token).map { event -> event.id to send(event.record, sendDeadline) }
        val ackDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(ACK_WAIT_SECONDS)
        for ((id, future) in sends) {
            val delivered = awaitDelivery(future, ackDeadline)
            if (completeClaim(id, token, delivered) && !delivered) {
                log.warn("Relationship outbox send failed for event {}; retry scheduled", id)
            }
        }
    }

    // One autocommit statement releases all row locks before returning the records.
    // Claimed and backed-off heads still block successors and dependent events.
    private fun claimBatch(token: UUID): List<ClaimedEvent> =
        jdbc
            .sql(
                """
                WITH candidates AS (
                    SELECT event.id
                    FROM relationship_outbox event
                    WHERE event.published_at IS NULL
                      AND event.next_attempt_at <= statement_timestamp()
                      AND (event.claim_expires_at IS NULL OR event.claim_expires_at <= statement_timestamp())
                      AND NOT EXISTS (
                          SELECT 1 FROM relationship_outbox prior
                          WHERE prior.partition_key = event.partition_key
                            AND prior.sequence_number < event.sequence_number
                            AND prior.published_at IS NULL
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM relationship_outbox cause
                          WHERE cause.id = event.causation_id AND cause.published_at IS NULL
                      )
                    ORDER BY event.sequence_number
                    LIMIT :batchSize FOR UPDATE OF event SKIP LOCKED
                ),
                claimed AS (
                    UPDATE relationship_outbox event
                    SET claim_token = :token,
                        claim_expires_at = clock_timestamp() + interval '2 minutes'
                    FROM candidates
                    WHERE event.id = candidates.id
                    RETURNING event.id, event.partition_key, event.payload, event.sequence_number
                )
                SELECT id, partition_key, payload FROM claimed ORDER BY sequence_number
                """.trimIndent(),
            ).param("batchSize", BATCH_SIZE)
            .param("token", token)
            .query { row, _ ->
                val record =
                    ProducerRecord(RELATIONSHIP_TOPIC, row.getString("partition_key"), row.getString("payload"))
                record.headers().add("content-type", "application/cloudevents+json".toByteArray())
                ClaimedEvent(row.getObject("id", UUID::class.java), record)
            }.list()

    private fun send(
        record: ProducerRecord<String, String>,
        deadline: Long,
    ): CompletableFuture<SendResult<String, String>>? {
        if (deadline - System.nanoTime() <= 0) return null
        return try {
            kafka.send(record)
        } catch (_: KafkaException) {
            null
        } catch (_: org.apache.kafka.common.KafkaException) {
            null
        }
    }

    private fun awaitDelivery(
        future: CompletableFuture<SendResult<String, String>>?,
        deadline: Long,
    ): Boolean {
        if (future == null) return false
        return try {
            future.get((deadline - System.nanoTime()).coerceAtLeast(0), TimeUnit.NANOSECONDS)
            true
        } catch (_: ExecutionException) {
            false
        } catch (_: TimeoutException) {
            false
        } catch (_: CancellationException) {
            false
        }
    }

    // A lost acknowledgement or lease may lead to redelivery with the original event ID.
    private fun completeClaim(
        id: UUID,
        token: UUID,
        delivered: Boolean,
    ): Boolean =
        jdbc
            .sql(
                """
                UPDATE relationship_outbox
                SET published_at = CASE WHEN :delivered THEN clock_timestamp() ELSE NULL END,
                    next_attempt_at = CASE WHEN :delivered THEN next_attempt_at
                                           ELSE clock_timestamp() + interval '5 seconds' END,
                    claim_token = NULL,
                    claim_expires_at = NULL
                WHERE id = :id AND published_at IS NULL AND claim_token = :token
                  AND claim_expires_at > clock_timestamp()
                """.trimIndent(),
            ).param("id", id)
            .param("token", token)
            .param("delivered", delivered)
            .update() == 1

    private data class ClaimedEvent(
        val id: UUID,
        val record: ProducerRecord<String, String>,
    )

    private companion object {
        const val BATCH_SIZE = 16

        // With max.block.ms=5000, all 16 submissions plus the shared ack wait fit in the two-minute lease.
        const val SEND_WINDOW_SECONDS = 85L
        const val ACK_WAIT_SECONDS = 10L
    }
}
