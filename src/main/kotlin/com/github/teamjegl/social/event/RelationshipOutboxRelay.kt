package com.github.teamjegl.social.event

import org.apache.kafka.clients.producer.ProducerRecord
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.KafkaException
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.util.UUID
import java.util.concurrent.ExecutionException

internal const val RELATIONSHIP_TOPIC = "social.relationship.events"

@Component
@ConditionalOnProperty("social.kafka.enabled", havingValue = "true", matchIfMissing = true)
class RelationshipOutboxRelay(
    private val jdbc: JdbcClient,
    private val kafka: KafkaTemplate<String, String>,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${social.kafka.relay-delay-ms:250}")
    @Transactional(rollbackFor = [Exception::class])
    fun publish() {
        val (id, record) = nextEvent() ?: return
        if (send(record)) {
            jdbc
                .sql("UPDATE relationship_outbox SET published_at = clock_timestamp() WHERE id = :id")
                .param("id", id)
                .update()
        } else {
            log.warn("Relationship outbox send failed for event {}; retry scheduled", id)
            jdbc
                .sql(
                    """
                    UPDATE relationship_outbox
                    SET next_attempt_at = clock_timestamp() + interval '5 seconds'
                    WHERE id = :id
                    """.trimIndent(),
                )
                .param("id", id)
                .update()
        }
    }

    private fun nextEvent(): Pair<UUID, ProducerRecord<String, String>>? =
        jdbc
            .sql(
                """
                SELECT event.id, event.partition_key, event.payload
                FROM relationship_outbox event
                WHERE event.published_at IS NULL
                  AND event.next_attempt_at <= clock_timestamp()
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
                LIMIT 1 FOR UPDATE OF event SKIP LOCKED
                """.trimIndent(),
            ).query { row, _ ->
                val record =
                    ProducerRecord(RELATIONSHIP_TOPIC, row.getString("partition_key"), row.getString("payload"))
                record.headers().add("content-type", "application/cloudevents+json".toByteArray())
                row.getObject("id", UUID::class.java) to record
            }.optional()
            .orElse(null)

    // Wait for the producer's bounded delivery attempt while retaining the row lock.
    // If acknowledgement succeeds but the DB commit fails, a retry keeps the same event ID.
    private fun send(record: ProducerRecord<String, String>): Boolean =
        try {
            kafka.send(record).get()
            true
        } catch (_: ExecutionException) {
            false
        } catch (_: KafkaException) {
            false
        } catch (_: org.apache.kafka.common.KafkaException) {
            false
        }
}
