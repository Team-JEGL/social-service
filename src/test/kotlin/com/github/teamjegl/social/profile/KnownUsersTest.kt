package com.github.teamjegl.social.profile

import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID

class KnownUsersTest {
    @Test
    fun `absence fails closed and repeated writes persist a single user`() {
        val local = System.getenv("SOCIAL_TEST_JDBC_URL")
        if (local != null) {
            val username = requireNotNull(System.getenv("SOCIAL_TEST_JDBC_USER"))
            verifyProjection(DriverManagerDataSource(local, username, ""))
        } else {
            PostgreSQLContainer("postgres:18.7").use { postgres ->
                postgres.start()
                verifyProjection(DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password))
            }
        }
    }

    private fun verifyProjection(dataSource: DriverManagerDataSource) {
        Flyway
            .configure()
            .dataSource(dataSource)
            .load()
            .migrate()
        val jdbc = JdbcClient.create(dataSource)
        val id = UUID.randomUUID()
        TransactionTemplate(JdbcTransactionManager(dataSource)).executeWithoutResult { transaction ->
            transaction.setRollbackOnly()
            val knownUsers = KnownUsers(jdbc)
            assertThat(knownUsers.exists(id)).isFalse()
            knownUsers.record(id)
            knownUsers.record(id)

            assertThat(KnownUsers(jdbc).exists(id)).isTrue()
            assertThat(
                jdbc
                    .sql("SELECT COUNT(*) FROM known_users WHERE user_id = :id")
                    .param("id", id)
                    .query(Long::class.javaObjectType)
                    .single(),
            ).isEqualTo(1L)
        }
    }
}
