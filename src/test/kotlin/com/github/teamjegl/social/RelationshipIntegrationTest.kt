package com.github.teamjegl.social

import com.github.teamjegl.common.core.UuidV7Generator
import com.github.teamjegl.social.profile.KnownUsers
import com.github.teamjegl.social.relationship.RelationshipService
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RelationshipIntegrationTest
    @Autowired
    constructor(
        private val service: RelationshipService,
        private val transactions: TransactionTemplate,
        private val mapper: ObjectMapper,
        @LocalServerPort private val port: Int,
    ) {
        @MockitoBean
        private lateinit var knownUsers: KnownUsers

        @Test
        fun `public follows are immediate and reciprocal follows are mutual`() {
            val owner = user()
            val other = user()

            val first = call("PUT", "/following/$other", owner)
            assertThat(first.statusCode()).isEqualTo(200)
            assertThat(json(first)["state"].asString()).isEqualTo("ACTIVE")
            assertThat(json(first)["mutual"].asBoolean()).isFalse()

            assertThat(json(call("PUT", "/following/$owner", other))["mutual"].asBoolean()).isTrue()
            assertThat(json(call("GET", "/relationships/$other", owner))["mutual"].asBoolean()).isTrue()
            assertThat(call("DELETE", "/following/$other", owner).statusCode()).isEqualTo(204)
            assertThat(json(call("GET", "/relationships/$other", owner))["mutual"].asBoolean()).isFalse()
            val recreated = call("PUT", "/following/$other", owner)
            assertThat(json(recreated)["relationshipId"]).isEqualTo(json(first)["relationshipId"])
        }

        @Test
        fun `private requests can be approved cancelled rejected or removed by followee`() {
            val requester = user()
            val target = user()

            assertThat(call("PATCH", "/social-settings", target, """{"followApproval":"PRIVATE"}""").statusCode())
                .isEqualTo(200)
            val outgoing = "/following/$target"
            val incoming = "/follow-requests/$requester"
            val pending = json(call("PUT", outgoing, requester))
            assertThat(pending["state"].asString()).isEqualTo("REQUESTED")
            assertThat(pending["activatedAt"].isNull).isTrue()
            assertThat(json(call("GET", "/followers", target))["items"].size()).isZero()
            assertThat(json(call("GET", "/follow-requests", target))["items"].size()).isEqualTo(1)
            assertThat(call("DELETE", outgoing, requester).statusCode()).isEqualTo(204)
            assertThat(call("POST", "$incoming/approval", target).statusCode()).isEqualTo(404)

            call("PUT", outgoing, requester)
            assertThat(call("DELETE", incoming, target).statusCode()).isEqualTo(204)
            assertThat(call("DELETE", incoming, target).statusCode()).isEqualTo(204)
            assertThat(json(call("GET", "/follow-requests", target))["items"].size()).isZero()

            call("PUT", outgoing, requester)
            val approved = call("POST", "$incoming/approval", target)
            assertThat(json(approved)["state"].asString()).isEqualTo("ACTIVE")
            assertThat(call("POST", "$incoming/approval", target).body()).isEqualTo(approved.body())
            assertThat(call("DELETE", "/followers/$requester", target).statusCode()).isEqualTo(204)
            assertThat(json(call("GET", "/followers", target))["items"].size()).isZero()
        }

        @Test
        fun `following uses descending keyset pages and validates input`() {
            val owner = user()
            val earlier = user()
            val later = user()
            call("PUT", "/following/$earlier", owner)
            call("PUT", "/following/$later", owner)

            val first = json(call("GET", "/following?limit=1&state=ACTIVE", owner))
            assertThat(first["items"][0]["followeeId"].asString()).isEqualTo(later.toString())
            assertThat(first["hasNext"].asBoolean()).isTrue()
            val second = json(call("GET", "/following?limit=1&cursor=${first["nextCursor"].asString()}", owner))
            assertThat(second["items"][0]["followeeId"].asString()).isEqualTo(earlier.toString())
            assertThat(second["hasNext"].asBoolean()).isFalse()
            assertThat(second["nextCursor"].isNull).isTrue()
            assertThat(call("GET", "/following?limit=101", owner).statusCode()).isEqualTo(400)
            assertThat(json(call("GET", "/following?cursor=bad", owner))["code"].asString())
                .isEqualTo("PAGINATION_CURSOR_INVALID")
        }

        @Test
        fun `block removes both directions and mute stays private`() {
            val owner = user()
            val other = user()
            call("PUT", "/following/$other", owner)
            call("PATCH", "/social-settings", owner, """{"followApproval":"PRIVATE"}""")
            call("PUT", "/following/$owner", other)

            assertThat(call("PUT", "/mutes/$other", owner).statusCode()).isEqualTo(200)
            assertThat(call("PUT", "/blocks/$other", owner).statusCode()).isEqualTo(200)
            val mine = json(call("GET", "/relationships/$other", owner))
            val theirs = json(call("GET", "/relationships/$owner", other))
            assertThat(mine["outgoing"].asString()).isEqualTo("NONE")
            assertThat(mine["incoming"].asString()).isEqualTo("NONE")
            assertThat(mine["blocking"].asBoolean()).isTrue()
            assertThat(mine["muting"].asBoolean()).isTrue()
            assertThat(theirs["blocking"].asBoolean()).isFalse()
            assertThat(theirs["muting"].asBoolean()).isFalse()
            assertThat(call("DELETE", "/blocks/$other", owner).statusCode()).isEqualTo(204)
            assertThat(call("DELETE", "/mutes/$other", owner).statusCode()).isEqualTo(204)
            assertThat(json(call("GET", "/following", owner))["items"].size()).isZero()
        }

        @Test
        fun `writes enforce subject scope audience and known account checks`() {
            val owner = user()
            val other = user()
            assertThat(call("GET", "/following", null).statusCode()).isEqualTo(401)
            assertThat(call("GET", "/following", owner, scope = "other:read").statusCode()).isEqualTo(403)
            assertThat(call("PUT", "/following/$other", owner, scope = "social.relationship:read").statusCode())
                .isEqualTo(403)
            assertThat(call("GET", "/following", owner, claims = mapOf("aud" to listOf("user-service"))).statusCode())
                .isEqualTo(401)
            assertThat(json(call("PUT", "/following/$owner", owner))["code"].asString())
                .isEqualTo("SOCIAL_SELF_RELATION_NOT_ALLOWED")
            assertThat(json(call("PUT", "/following/${id()}", owner))["code"].asString())
                .isEqualTo("SOCIAL_USER_NOT_FOUND")
        }

        @Test
        fun `parallel duplicate requests produce one relationship and rollback leaves no row`() {
            val owner = user()
            val other = user()
            val pool = Executors.newFixedThreadPool(2)
            try {
                val calls = List(2) { Callable { service.follow(owner, other).relationshipId } }
                val ids = pool.invokeAll(calls).map { it.get() }
                assertThat(ids.distinct()).hasSize(1)
            } finally {
                pool.shutdownNow()
            }

            val rolledBack = user()
            transactions.executeWithoutResult {
                service.follow(owner, rolledBack)
                it.setRollbackOnly()
            }
            assertThat(service.status(owner, rolledBack).outgoing).isEqualTo("NONE")
        }

        private fun id(): UUID = ids.next()

        private fun user(): UUID = id().also { Mockito.`when`(knownUsers.exists(it)).thenReturn(true) }

        private fun json(response: HttpResponse<String>): JsonNode = mapper.readTree(response.body())

        private fun call(
            method: String,
            path: String,
            subject: UUID?,
            body: String? = null,
            scope: String = "social.relationship:read social.relationship:write",
            claims: Map<String, Any> = emptyMap(),
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI("http://127.0.0.1:$port/api/v1/me$path"))
                    .timeout(Duration.ofSeconds(10))
            subject?.let {
                request.header("Authorization", "Bearer ${MockIssuer.token(it.toString(), scope, overrides = claims)}")
            }
            val publisher =
                if (body == null) {
                    HttpRequest.BodyPublishers.noBody()
                } else {
                    request.header("Content-Type", "application/merge-patch+json")
                    HttpRequest.BodyPublishers.ofString(body)
                }
            return client.send(request.method(method, publisher).build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private val client = HttpClient.newHttpClient()
            private val ids = UuidV7Generator()

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) {
                val local = System.getenv("SOCIAL_TEST_JDBC_URL")
                if (local == null) {
                    val postgres = PostgreSQLContainer("postgres:18.7").apply { start() }
                    registry.add("spring.datasource.url", postgres::getJdbcUrl)
                    registry.add("spring.datasource.username", postgres::getUsername)
                    registry.add("spring.datasource.password", postgres::getPassword)
                } else {
                    registry.add("spring.datasource.url") { local }
                    val user = requireNotNull(System.getenv("SOCIAL_TEST_JDBC_USER"))
                    registry.add("spring.datasource.username") { user }
                    registry.add("spring.datasource.password") { "" }
                }
                registry.add("social.security.issuer", MockIssuer::issuer)
                registry.add("social.security.jwk-set-uri", MockIssuer::jwks)
                registry.add("social.kafka.enabled") { false }
                registry.add("social.profile.enabled") { false }
            }
        }
    }
