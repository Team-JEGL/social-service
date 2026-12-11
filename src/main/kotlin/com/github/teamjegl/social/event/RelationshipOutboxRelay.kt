package com.github.teamjegl.social.event

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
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
    kafkaProperties: KafkaProperties,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val ackWaitMs: Long
    private val sendWindowNanos: Long

    init {
        val producerProperties = KafkaConfigBuilder.of(kafkaProperties).producer().build()
        ackWaitMs = timeoutMs(producerProperties, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)
        val maxBlockMs = timeoutMs(producerProperties, ProducerConfig.MAX_BLOCK_MS_CONFIG)

        // Divide the remaining time before multiplying so an oversized max.block.ms cannot overflow.
        require(ackWaitMs < CLAIM_LEASE_MS && maxBlockMs <= (CLAIM_LEASE_MS - 1 - ackWaitMs) / BATCH_SIZE) {
            "Relationship outbox requires $BATCH_SIZE * max.block.ms ($maxBlockMs) + " +
                "delivery.timeout.ms ($ackWaitMs) to be less than the claim lease ($CLAIM_LEASE_MS ms)"
        }
        sendWindowNanos = TimeUnit.MILLISECONDS.toNanos(BATCH_SIZE * maxBlockMs)
    }

    private fun timeoutMs(
        producerProperties: Map<String, Any>,
        key: String,
    ): Long {
        val millis = producerProperties[key]?.toString()?.toLongOrNull()
        require(millis != null && millis >= 0) { "Kafka producer $key must be a non-negative integer in milliseconds" }
        return millis
    }

    @Scheduled(fixedDelayString = "\${social.kafka.relay-delay-ms:250}")
    fun publish() {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "Relationship outbox dispatch requires autocommit JDBC statements"
        }
        val token = UUID.randomUUID()
        val batch = claimBatch(token)
        val sendDeadline = System.nanoTime() + sendWindowNanos
        val sends = batch.map { event -> event.id to send(event.record, sendDeadline) }
        val ackDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ackWaitMs)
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
                        claim_expires_at = clock_timestamp() + interval '$CLAIM_LEASE_MS milliseconds'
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
        // A zero max.block.ms still allows immediate submissions.
        if (sendWindowNanos > 0 && deadline - System.nanoTime() <= 0) return null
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

        const val CLAIM_LEASE_MS = 120_000L
    }
}
