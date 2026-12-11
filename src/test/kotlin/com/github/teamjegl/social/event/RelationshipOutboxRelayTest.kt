package com.github.teamjegl.social.event

import org.apache.kafka.clients.producer.ProducerRecord
import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.mockito.Mockito
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RelationshipOutboxRelayTest {
    private val schema = "relay_test_" + UUID.randomUUID().toString().replace("-", "")
    private val postgres =
        if (System.getenv("SOCIAL_TEST_JDBC_URL") == null) PostgreSQLContainer("postgres:18.7") else null
    private lateinit var dataSource: DriverManagerDataSource
    private lateinit var db: JdbcClient

    @BeforeAll
    fun migrate() {
        postgres?.start()
        val url = postgres?.jdbcUrl ?: requireNotNull(System.getenv("SOCIAL_TEST_JDBC_URL"))
        val user = postgres?.username ?: requireNotNull(System.getenv("SOCIAL_TEST_JDBC_USER"))
        dataSource = DriverManagerDataSource(url, user, postgres?.password.orEmpty())
        Flyway
            .configure()
            .dataSource(dataSource)
            .schemas(schema)
            .load()
            .migrate()
        dataSource.schema = schema
        db = JdbcClient.create(dataSource)
    }

    @AfterAll
    fun clean() {
        try {
            if (::db.isInitialized) db.sql("DROP SCHEMA $schema CASCADE").update()
        } finally {
            postgres?.stop()
        }
    }

    @BeforeEach
    fun clearOutbox() {
        db.sql("TRUNCATE relationship_outbox").update()
    }

    @Test
    fun `submits a batch before waiting and releases locks while maintaining partition and cause order`() {
        val partition = UUID.randomUUID()
        val first = insert(partition)
        val successor = insert(partition)
        val dependant = insert(cause = first)
        val independent = insert()
        val submitted = mutableListOf<UUID>()
        val otherWorker = relay { error("No head is eligible while the first batch waits") }
        val pending =
            object : CompletableFuture<SendResult<String, String>>() {
                override fun get(
                    timeout: Long,
                    unit: TimeUnit,
                ): SendResult<String, String>? {
                    assertThat(unit.toNanos(timeout)).isBetween(0L, TimeUnit.MILLISECONDS.toNanos(ACK_WAIT_MS))
                    assertThat(submitted).containsExactly(first, independent)
                    assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse()
                    TransactionTemplate(DataSourceTransactionManager(dataSource)).executeWithoutResult {
                        val locked =
                            db
                                .sql("SELECT id FROM relationship_outbox WHERE id = :id FOR UPDATE NOWAIT")
                                .param("id", first)
                                .query(UUID::class.java)
                                .single()
                        assertThat(locked).isEqualTo(first)
                    }
                    otherWorker.publish()
                    complete(null)
                    return super.get(timeout, unit)
                }
            }
        val worker =
            relay { id ->
                assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse()
                submitted += id
                if (id == first) pending else acknowledged()
            }

        worker.publish()
        assertThat(submitted).containsExactly(first, independent)
        worker.publish()
        assertThat(submitted).containsExactly(first, independent, successor, dependant)
    }

    @Test
    fun `reclaims an expired claim and ignores the old owner's successful acknowledgement`() {
        val head = insert()
        val dependant = insert(cause = head)
        val retried = mutableListOf<UUID>()
        val recoveringWorker =
            relay { id ->
                retried += id
                CompletableFuture.failedFuture(IllegalStateException("delivery failed"))
            }
        val originalWorker =
            relay {
                db
                    .sql("UPDATE relationship_outbox SET claim_expires_at = now() WHERE id = :id")
                    .param("id", head)
                    .update()
                recoveringWorker.publish()
                acknowledged()
            }

        originalWorker.publish()
        assertThat(retried).containsExactly(head)
        val afterRecovery = relay { error("Backoff must block both the recovered head and its dependant") }
        afterRecovery.publish()

        db
            .sql("UPDATE relationship_outbox SET next_attempt_at = now() WHERE id = :id")
            .param("id", head)
            .update()
        val worker =
            relay { id ->
                retried += id
                acknowledged()
            }
        worker.publish()
        worker.publish()
        assertThat(retried).containsExactly(head, head, dependant)
    }

    private fun insert(
        partition: UUID = UUID.randomUUID(),
        cause: UUID? = null,
    ): UUID {
        val id = UUID.randomUUID()
        db
            .sql(
                """
                INSERT INTO relationship_outbox (id, partition_key, causation_id, payload, created_at)
                VALUES (:id, :partition, :cause, :payload, now())
                """.trimIndent(),
            ).param("id", id)
            .param("partition", partition)
            .param("cause", cause)
            .param("payload", id.toString())
            .update()
        return id
    }

    private fun relay(send: (UUID) -> CompletableFuture<SendResult<String, String>>): RelationshipOutboxRelay {
        @Suppress("UNCHECKED_CAST")
        val kafka = Mockito.mock(KafkaTemplate::class.java) as KafkaTemplate<String, String>
        Mockito.`when`(kafka.send(Mockito.any<ProducerRecord<String, String>>())).thenAnswer {
            val record = it.getArgument<ProducerRecord<String, String>>(0)
            send(UUID.fromString(record.value()))
        }
        val kafkaProperties =
            KafkaProperties().apply {
                producer.properties["delivery.timeout.ms"] = ACK_WAIT_MS.toString()
                producer.properties["max.block.ms"] = "5000"
            }
        return RelationshipOutboxRelay(db, kafka, kafkaProperties)
    }

    private fun acknowledged(): CompletableFuture<SendResult<String, String>> = CompletableFuture.completedFuture(null)

    private companion object {
        const val ACK_WAIT_MS = 2000L
    }
}
