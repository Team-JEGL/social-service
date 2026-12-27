package com.github.teamjegl.social.web

import com.github.teamjegl.common.core.UuidV7Generator
import com.github.teamjegl.social.relationship.MAX_LOOKUP_AUTHORS
import com.github.teamjegl.social.relationship.RelationshipFailure
import com.github.teamjegl.social.relationship.RelationshipLookupItem
import com.github.teamjegl.social.relationship.RelationshipLookupResponse
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.dao.QueryTimeoutException
import org.springframework.dao.TransientDataAccessResourceException
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.jdbc.CannotGetJdbcConnectionException
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.transaction.CannotCreateTransactionException
import org.springframework.transaction.TransactionTimedOutException
import tools.jackson.databind.ObjectMapper
import java.time.Instant

class InternalRelationshipLookupWebTest {
    private val mapper = ObjectMapper()
    private val ids = UuidV7Generator()
    private val security = SocialSecurity(SocialSecurityProperties(issuer = "https://auth.example.test"))
    private val openApi = InternalLookupOpenApiContract()

    @Test
    fun `OpenAPI lookup operation schema matches examples, serialized DTOs, and rejects invalid payloads`() {
        assertThat(openApi.operation.path("operationId").asText()).isEqualTo("lookupRelationshipsInternal")
        assertThat(openApi.requestErrors(openApi.exampleRequest())).isEmpty()
        assertThat(openApi.responseErrors(openApi.exampleResponse())).isEmpty()

        val parsedExample = parseLookupRequest(mapper.readTree(openApi.exampleRequest()))
        assertThat(parsedExample.authorIds).hasSize(3)

        val serializedResponse =
            mapper.writeValueAsString(
                RelationshipLookupResponse(
                    listOf(
                        RelationshipLookupItem(ids.next(), following = true, blocked = false),
                        RelationshipLookupItem(ids.next(), following = false, blocked = true),
                    ),
                ),
            )
        assertThat(openApi.responseErrors(serializedResponse)).isEmpty()
        val extraResponse = """{"items":[{"authorId":"${ids.next()}","following":true,"blocked":false,"extra":1}]}"""
        assertThat(openApi.responseErrors(extraResponse)).isNotEmpty()
        assertThat(openApi.requestErrors("""{"viewerId":"${ids.next()}","authorIds":[]}""")).isNotEmpty()
        assertThat(openApi.requestErrors("""{"viewerId":"${ids.next()}","authorIds":["${ids.next()}"],"extra":1}"""))
            .isNotEmpty()
    }

    @Test
    fun `parseLookupRequest accepts valid payload and rejects malformed inputs`() {
        val viewer = ids.next()
        val first = ids.next()
        val second = ids.next()

        val parsed = parseLookupRequest(mapper.readTree("""{"viewerId":"$viewer","authorIds":["$first","$second"]}"""))
        assertThat(parsed.viewerId).isEqualTo(viewer)
        assertThat(parsed.authorIds).containsExactly(first, second)

        val hundred = List(MAX_LOOKUP_AUTHORS) { "\"${ids.next()}\"" }.joinToString(",")
        val hundredPayload = """{"viewerId":"$viewer","authorIds":[$hundred]}"""
        assertThat(openApi.requestErrors(hundredPayload)).isEmpty()
        assertThat(parseLookupRequest(mapper.readTree(hundredPayload)).authorIds)
            .hasSize(MAX_LOOKUP_AUTHORS)

        val overLimit = List(MAX_LOOKUP_AUTHORS + 1) { "\"${ids.next()}\"" }.joinToString(",")
        val invalidPayloads =
            listOf(
                "[]",
                "null",
                "{}",
                """{"viewerId":"$viewer"}""",
                """{"authorIds":["$first"]}""",
                """{"viewerId":"$viewer","authorIds":["$first"],"extra":true}""",
                """{"viewerId":null,"authorIds":["$first"]}""",
                """{"viewerId":123,"authorIds":["$first"]}""",
                """{"viewerId":"$viewer","authorIds":null}""",
                """{"viewerId":"$viewer","authorIds":"$first"}""",
                """{"viewerId":"$viewer","authorIds":[]}""",
                """{"viewerId":"$viewer","authorIds":[$overLimit]}""",
                """{"viewerId":"$viewer","authorIds":[123]}""",
                """{"viewerId":"$viewer","authorIds":[null]}""",
                """{"viewerId":"$viewer","authorIds":["$first","$first"]}""",
                """{"viewerId":"550e8400-e29b-41d4-a716-446655440000","authorIds":["$first"]}""",
                """{"viewerId":"$viewer","authorIds":["${first.toString().uppercase()}"]}""",
                """{"viewerId":"not-a-uuid","authorIds":["$first"]}""",
            )
        for (payload in invalidPayloads) {
            assertThatThrownBy { parseLookupRequest(mapper.readTree(payload)) }
                .describedAs(payload)
                .isInstanceOf(RelationshipFailure::class.java)
                .extracting("status", "code")
                .containsExactly(400, "VALIDATION_FAILED")
        }
    }

    @Test
    fun `internalLookupToken accepts only allowed client_credentials service tokens`() {
        assertThat(security.internalLookupToken(jwt("svc-content", "svc-content"))).isTrue()
        assertThat(security.internalLookupToken(jwt("svc-activity", "svc-activity"))).isTrue()
        assertThat(security.internalLookupToken(jwt("svc-user", "svc-user"))).isTrue()
        assertThat(security.internalLookupToken(jwt("svc-community", "svc-community"))).isTrue()

        assertThat(security.internalLookupToken(jwt("svc-reward", "svc-reward"))).isFalse()
        assertThat(security.internalLookupToken(jwt("svc-ai-agent", "svc-ai-agent"))).isFalse()
        assertThat(security.internalLookupToken(jwt("web-bff", "web-bff"))).isFalse()
        assertThat(security.internalLookupToken(jwt("svc-activity", "svc-content"))).isFalse()
        assertThat(security.internalLookupToken(jwt("svc-content", "svc-user"))).isFalse()
        assertThat(security.internalLookupToken(jwt(ids.next().toString(), "svc-content"))).isFalse()

        for (claim in listOf("roles", "auth_time", "amr", "sid", "acr")) {
            val extra = mapOf(claim to "present")
            assertThat(security.internalLookupToken(jwt("svc-content", "svc-content", extra)))
                .describedAs("forbidden claim $claim")
                .isFalse()
        }
    }

    @Test
    fun `problems maps storage outages to 503 SERVICE_UNAVAILABLE matching OpenAPI Problem schema`() {
        val problems = Problems(mapper)
        val failures =
            listOf(
                CannotCreateTransactionException("Could not open JDBC Connection for transaction"),
                TransactionTimedOutException("Transaction timed out"),
                CannotGetJdbcConnectionException("db down"),
                TransientDataAccessResourceException("pool unavailable"),
                QueryTimeoutException("statement timed out"),
            )
        for (failure in failures) {
            val request = MockHttpServletRequest("POST", "/api/v1/internal/relationships/lookup")
            val response = MockHttpServletResponse()
            problems.handle(failure, request, response)
            assertThat(response.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE.value())
            assertThat(response.contentType).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON_VALUE)
            val body = response.contentAsString
            assertThat(openApi.problemErrors(body)).isEmpty()
            val problem = mapper.readTree(body)
            assertThat(problem["code"].asString()).isEqualTo("SERVICE_UNAVAILABLE")
            assertThat(problem["type"].asString()).isEqualTo("urn:team-jegl:problem:service-unavailable")
            assertThat(problem["instance"].asString()).isEqualTo("/api/v1/internal/relationships/lookup")
        }
    }

    private fun jwt(
        subject: String,
        clientId: String,
        extraClaims: Map<String, Any> = emptyMap(),
    ): Jwt {
        val now = Instant.now()
        val builder =
            Jwt
                .withTokenValue("token")
                .header("alg", "RS256")
                .header("kid", "test-key")
                .subject(subject)
                .claim("client_id", clientId)
                .claim("scope", "social.relationship.internal:read")
                .issuedAt(now)
                .expiresAt(now.plusSeconds(300))
        extraClaims.forEach { (key, value) -> builder.claim(key, value) }
        return builder.build()
    }
}
