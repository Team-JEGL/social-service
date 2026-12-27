package com.github.teamjegl.social

import com.github.teamjegl.common.core.UuidV7Generator
import com.github.teamjegl.social.event.RelationshipEventContract
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.BLOCK_CREATED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_DELETED
import com.github.teamjegl.social.event.RelationshipOutboxRelay
import com.github.teamjegl.social.profile.KnownUsers
import com.github.teamjegl.social.relationship.RelationshipService
import com.github.teamjegl.social.web.InternalLookupOpenApiContract
import org.apache.kafka.clients.producer.ProducerRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RelationshipIntegrationTest
    @Autowired
    constructor(
        private val service: RelationshipService,
        private val knownUsers: KnownUsers,
        private val db: JdbcClient,
        private val kafkaProperties: KafkaProperties,
        private val transactions: TransactionTemplate,
        private val mapper: ObjectMapper,
        @LocalServerPort private val port: Int,
    ) {
        private val eventContract = RelationshipEventContract()
        private val lookupContract = InternalLookupOpenApiContract()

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
            val relationshipId = json(first)["relationshipId"].asString()
            assertThat(json(recreated)["relationshipId"].asString()).isEqualTo(relationshipId)
            val events = outboxByUser(other).filter { it["partitionkey"].asString() == relationshipId }
            assertThat(events.map { it["type"].asString() }).containsExactly(
                "social.relationship.follow-created.v2",
                "social.relationship.follow-deleted.v2",
                "social.relationship.follow-created.v2",
            )
            assertThat(events.map { it.at("/data/version").asLong() }).containsExactly(1L, 2L, 3L)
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
        fun `pending follow requests stay actionable after switching to public`() {
            val target = user()
            val approvedRequester = user()
            val rejectedRequester = user()
            val outgoing = "/following/$target"

            assertThat(call("PATCH", "/social-settings", target, """{"followApproval":"PRIVATE"}""").statusCode())
                .isEqualTo(200)
            val pending = json(call("PUT", outgoing, approvedRequester))
            assertThat(pending["state"].asString()).isEqualTo("REQUESTED")
            assertThat(json(call("PUT", outgoing, rejectedRequester))["state"].asString()).isEqualTo("REQUESTED")

            val settings = call("PATCH", "/social-settings", target, """{"followApproval":"PUBLIC"}""")
            assertThat(settings.statusCode()).isEqualTo(200)
            assertThat(json(settings)["followApproval"].asString()).isEqualTo("PUBLIC")
            for (requester in listOf(approvedRequester, rejectedRequester)) {
                val relationship = json(call("GET", "/relationships/$requester", target))
                assertThat(relationship["incoming"].asString()).isEqualTo("REQUESTED")
            }

            val repeated = json(call("PUT", outgoing, approvedRequester))
            assertThat(repeated["state"].asString()).isEqualTo("REQUESTED")
            assertThat(repeated["relationshipId"]).isEqualTo(pending["relationshipId"])

            val approved = call("POST", "/follow-requests/$approvedRequester/approval", target)
            assertThat(approved.statusCode()).isEqualTo(200)
            assertThat(json(approved)["state"].asString()).isEqualTo("ACTIVE")
            assertThat(call("DELETE", "/follow-requests/$rejectedRequester", target).statusCode()).isEqualTo(204)
            val rejected = json(call("GET", "/relationships/$rejectedRequester", target))
            assertThat(rejected["incoming"].asString()).isEqualTo("NONE")
            assertThat(json(call("GET", "/follow-requests", target))["items"].size()).isZero()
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
        fun `invalid query types return validation errors`() {
            val owner = user()
            for (query in listOf("state=FOO", "limit=abc")) {
                val response = call("GET", "/following?$query", owner)
                assertThat(response.statusCode()).isEqualTo(400)
                assertThat(json(response).path("code").asString()).isEqualTo("VALIDATION_FAILED")
            }
        }

        @Test
        fun `cursor uses ID as a tiebreaker for identical creation times`() {
            val owner = user()
            val ids = List(3) { service.follow(owner, user()).relationshipId.toString() }
            db
                .sql("UPDATE follow_relationship SET created_at = now() WHERE follower_id = :owner")
                .param("owner", owner)
                .update()

            var cursor: String? = null
            val actual =
                ids.map {
                    val suffix = cursor?.let { value -> "&cursor=$value" }.orEmpty()
                    val page = json(call("GET", "/following?limit=1$suffix", owner))
                    cursor = page["nextCursor"].stringValue()
                    page["items"][0]["relationshipId"].asString()
                }
            assertThat(actual).containsExactlyElementsOf(ids.sortedDescending())
            assertThat(cursor).isNull()
        }

        @Test
        fun `approval racing with cancellation leaves no relationship`() {
            val requester = user()
            val target = user()
            call("PATCH", "/social-settings", target, """{"followApproval":"PRIVATE"}""")
            service.follow(requester, target)

            val start = CountDownLatch(1)
            val pool = Executors.newFixedThreadPool(2)
            try {
                val approval =
                    pool.submit<HttpResponse<String>> {
                        start.await()
                        call("POST", "/follow-requests/$requester/approval", target)
                    }
                val cancellation =
                    pool.submit<HttpResponse<String>> {
                        start.await()
                        call("DELETE", "/following/$target", requester)
                    }
                start.countDown()
                assertThat(cancellation.get(15, TimeUnit.SECONDS).statusCode()).isEqualTo(204)
                val approvalStatus = approval.get(15, TimeUnit.SECONDS).statusCode()
                assertThat(approvalStatus).isIn(200, 404)
                val events = outboxByUser(requester)
                val expectedVersions = if (approvalStatus == 200) listOf(1L, 2L, 3L) else listOf(1L, 2L)
                assertThat(events.map { it.at("/data/version").asLong() }).containsExactlyElementsOf(expectedVersions)
                val event = events.last()
                val reason = if (approvalStatus == 200) "UNFOLLOWED" else "REQUEST_CANCELLED"
                assertThat(event["data"]["reason"].asString()).isEqualTo(reason)
                assertThat(service.status(requester, target).outgoing).isEqualTo("NONE")
            } finally {
                pool.shutdownNow()
            }
        }

        @Test
        fun `either direction of a block prevents following and approving`() {
            val owner = user()
            val other = user()
            service.block(owner, other)

            for ((caller, target) in listOf(owner to other, other to owner)) {
                val follow = call("PUT", "/following/$target", caller)
                val approve = call("POST", "/follow-requests/$target/approval", caller)
                for (response in listOf(follow, approve)) {
                    assertThat(response.statusCode()).isEqualTo(409)
                    assertThat(json(response)["code"].asString()).isEqualTo("SOCIAL_RELATIONSHIP_BLOCKED")
                }
                assertThat(service.status(caller, target).outgoing).isEqualTo("NONE")
            }

            service.unblock(owner, other)
            assertThat(call("PUT", "/following/$owner", other).statusCode()).isEqualTo(200)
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
            assertThat(outboxByUser(rolledBack)).isEmpty()
            assertThat(outboxByUser(other)).hasSize(1)
        }

        @Test
        fun `concurrent follow toggles keep relationship versions gapless in outbox order`() {
            val owner = user()
            val other = user()
            val rounds = 20
            val start = CountDownLatch(1)
            val pool = Executors.newFixedThreadPool(4)
            try {
                val calls =
                    List(rounds) { round ->
                        Callable {
                            start.await()
                            if (round % 2 == 0) service.follow(owner, other) else service.unfollow(owner, other)
                        }
                    }
                val futures = calls.map(pool::submit)
                start.countDown()
                futures.forEach { it.get(30, TimeUnit.SECONDS) }
            } finally {
                pool.shutdownNow()
            }

            val events = outboxByUser(other)
            assertThat(events).isNotEmpty()
            assertThat(events.map { it["partitionkey"].asString() }.distinct()).hasSize(1)
            assertThat(events.map { it.at("/data/version").asLong() })
                .containsExactlyElementsOf((1L..events.size.toLong()).toList())
        }

        @Test
        fun `block versions are retained per block ID and a new block has a new identity`() {
            val owner = user()
            val other = user()
            val first = service.block(owner, other)
            transactions.executeWithoutResult {
                service.unblock(owner, other)
                it.setRollbackOnly()
            }
            service.unblock(owner, other)
            service.unblock(owner, other)
            val next = service.block(owner, other)

            assertThat(next.blockId).isNotEqualTo(first.blockId)
            val events = outboxByUser(other)
            assertThat(events.map { it["partitionkey"].asString() })
                .containsExactly(first.blockId.toString(), first.blockId.toString(), next.blockId.toString())
            assertThat(events.map { it.at("/data/version").asLong() }).containsExactly(1L, 2L, 1L)
        }

        @Test
        fun `block deletion events preserve both states and share block causation`() {
            val owner = user()
            val other = user()
            service.follow(owner, other)
            call("PATCH", "/social-settings", owner, """{"followApproval":"PRIVATE"}""")
            service.follow(other, owner)

            service.block(owner, other)
            val events = outboxByUser(other)
            val cause = events.single { it["type"].asString() == BLOCK_CREATED }["id"].asString()
            val deleted = events.filter { it["type"].asString() == FOLLOW_DELETED }
            assertThat(deleted.map { it["causationid"].asString() }).containsExactly(cause, cause)
            assertThat(deleted.map { it["data"]["previousState"].asString() })
                .containsExactlyInAnyOrder("ACTIVE", "REQUESTED")
            assertThat(deleted.map { it["data"]["reason"].asString() }).containsOnly("BLOCKED")
        }

        @Test
        fun `relay retries a failed event and preserves order for its aggregate`() {
            val owner = user()
            val other = user()
            val follow = service.follow(owner, other)
            service.unfollow(owner, other)
            val expected = outboxByUser(other).map { it["id"].asString() }
            val sent = mutableListOf<String>()
            val kafka = mockKafka()
            val relay = RelationshipOutboxRelay(db, kafka, kafkaProperties)
            Mockito.`when`(kafka.send(Mockito.any<ProducerRecord<String, String>>())).thenAnswer {
                val record = it.getArgument<ProducerRecord<String, String>>(0)
                if (record.key() == follow.relationshipId.toString()) {
                    sent += mapper.readTree(record.value())["id"].asString()
                    if (sent.size == 1) {
                        return@thenAnswer CompletableFuture.failedFuture<SendResult<String, String>>(
                            IllegalStateException("test delivery failure"),
                        )
                    }
                }
                CompletableFuture.completedFuture<SendResult<String, String>>(null)
            }

            val backlog =
                db
                    .sql("SELECT count(*) FROM relationship_outbox WHERE published_at IS NULL")
                    .query(Int::class.java)
                    .single()
            repeat(backlog + 1) { relay.publish() }
            assertThat(sent).containsExactly(expected.first())

            db
                .sql("UPDATE relationship_outbox SET next_attempt_at = now() WHERE id = :id")
                .param("id", UUID.fromString(expected.first()))
                .update()
            repeat(expected.size) { relay.publish() }
            assertThat(sent).containsExactly(expected.first(), expected.first(), expected.last())
        }

        @Nested
        inner class InternalRelationshipLookupIntegrationTest {
            @Test
            fun `lookup returns active follows, ignores pending reverse and mutes, and allows both clients`() {
                val viewer = user()
                val activeFollowee = user()
                val pendingFollowee = user()
                val reverseFollower = user()
                val unfollowed = user()
                val muted = user()
                val unknownAuthor = id()

                service.follow(viewer, activeFollowee)
                call("PATCH", "/social-settings", pendingFollowee, """{"followApproval":"PRIVATE"}""")
                service.follow(viewer, pendingFollowee)
                service.follow(reverseFollower, viewer)
                service.follow(viewer, unfollowed)
                service.unfollow(viewer, unfollowed)
                service.mute(viewer, muted)
                service.mute(muted, viewer)

                val authors =
                    listOf(
                        unknownAuthor,
                        activeFollowee,
                        viewer,
                        pendingFollowee,
                        reverseFollower,
                        unfollowed,
                        muted,
                    )
                val outboxBefore = outboxCount()

                for (clientId in listOf("svc-content", "svc-activity", "svc-user", "svc-community")) {
                    val requestBody = lookupBody(viewer, authors)
                    assertThat(lookupContract.requestErrors(requestBody)).isEmpty()
                    val response = lookup(requestBody, serviceToken(clientId))
                    assertThat(response.statusCode()).isEqualTo(200)
                    assertThat(lookupContract.responseErrors(response.body())).isEmpty()
                    val items = json(response)["items"]
                    assertThat(items.size()).isEqualTo(authors.size)
                    assertThat((0 until items.size()).map { items[it]["authorId"].asString() })
                        .containsExactlyElementsOf(authors.map(UUID::toString))
                    for ((index, author) in authors.withIndex()) {
                        val item = items[index]
                        assertThat(item.size()).isEqualTo(3)
                        assertThat(item["following"].asBoolean()).isEqualTo(author == activeFollowee)
                        assertThat(item["blocked"].asBoolean()).isFalse()
                    }
                }

                val unknownViewer = id()
                val unknownBody = lookupBody(unknownViewer, listOf(activeFollowee, unknownAuthor))
                assertThat(lookupContract.requestErrors(unknownBody)).isEmpty()
                val unknownResponse = lookup(unknownBody, serviceToken("svc-content"))
                assertThat(unknownResponse.statusCode()).isEqualTo(200)
                assertThat(lookupContract.responseErrors(unknownResponse.body())).isEmpty()
                val unknownItems = json(unknownResponse)["items"]
                assertThat(unknownItems.all { !it["following"].asBoolean() && !it["blocked"].asBoolean() }).isTrue()
                assertThat(outboxCount()).isEqualTo(outboxBefore)
            }

            @Test
            fun `lookup treats either block direction identically and reflects unblock then reblock`() {
                val viewer = user()
                val blockedByViewer = user()
                val blockedViewer = user()
                val reblocked = user()

                service.follow(viewer, blockedViewer)
                service.block(blockedViewer, viewer)
                service.block(viewer, blockedByViewer)
                service.block(viewer, reblocked)

                val initial =
                    lookup(
                        lookupBody(viewer, listOf(blockedByViewer, blockedViewer, reblocked)),
                        serviceToken("svc-content"),
                    )
                assertThat(initial.statusCode()).isEqualTo(200)
                val initialItems = json(initial)["items"]
                for (index in 0 until 3) {
                    assertThat(initialItems[index].size()).isEqualTo(3)
                    assertThat(initialItems[index]["following"].asBoolean()).isFalse()
                    assertThat(initialItems[index]["blocked"].asBoolean()).isTrue()
                }

                service.unblock(viewer, reblocked)
                val unblocked = lookup(lookupBody(viewer, listOf(reblocked)), serviceToken("svc-activity"))
                assertThat(unblocked.statusCode()).isEqualTo(200)
                assertThat(json(unblocked)["items"][0]["blocked"].asBoolean()).isFalse()
                assertThat(json(unblocked)["items"][0]["following"].asBoolean()).isFalse()

                service.block(viewer, reblocked)
                val reblockedSame = lookup(lookupBody(viewer, listOf(reblocked)), serviceToken("svc-content"))
                assertThat(reblockedSame.statusCode()).isEqualTo(200)
                assertThat(json(reblockedSame)["items"][0]["blocked"].asBoolean()).isTrue()

                service.unblock(viewer, reblocked)
                service.block(reblocked, viewer)
                val reblockedReverse = lookup(lookupBody(viewer, listOf(reblocked)), serviceToken("svc-activity"))
                assertThat(reblockedReverse.statusCode()).isEqualTo(200)
                assertThat(json(reblockedReverse)["items"][0]["blocked"].asBoolean()).isTrue()
                assertThat(json(reblockedReverse)["items"][0]["following"].asBoolean()).isFalse()
            }

            @Test
            fun `lookup handles 100 authors in request order and lookup indexes exist`() {
                val viewer = user()
                val followed = user()
                val forwardBlocked = user()
                val reverseBlocked = user()
                service.follow(viewer, followed)
                service.block(viewer, forwardBlocked)
                service.block(reverseBlocked, viewer)

                val authors = listOf(followed, forwardBlocked, reverseBlocked, viewer) + List(96) { id() }
                val requestBody = lookupBody(viewer, authors)
                assertThat(lookupContract.requestErrors(requestBody)).isEmpty()
                val response = lookup(requestBody, serviceToken("svc-content"))
                assertThat(response.statusCode()).isEqualTo(200)
                assertThat(lookupContract.responseErrors(response.body())).isEmpty()
                val items = json(response)["items"]
                assertThat(items.size()).isEqualTo(100)
                assertThat((0 until items.size()).map { items[it]["authorId"].asString() })
                    .containsExactlyElementsOf(authors.map(UUID::toString))
                assertThat(items[0]["following"].asBoolean()).isTrue()
                assertThat(items[0]["blocked"].asBoolean()).isFalse()
                assertThat(items[1]["following"].asBoolean()).isFalse()
                assertThat(items[1]["blocked"].asBoolean()).isTrue()
                assertThat(items[2]["following"].asBoolean()).isFalse()
                assertThat(items[2]["blocked"].asBoolean()).isTrue()
                assertThat(items[3]["following"].asBoolean()).isFalse()
                assertThat(items[3]["blocked"].asBoolean()).isFalse()

                val indexes =
                    db
                        .sql("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
                        .query(String::class.java)
                        .list()
                assertThat(indexes).contains("follow_active_lookup", "block_reverse_lookup")
            }

            @Test
            fun `lookup rejects missing, non-Bearer, and invalid tokens with RFC 6750 challenges`() {
                val body = lookupBody(user(), listOf(user()))

                for (authHeader in listOf(null, "Basic dGVzdDp0ZXN0")) {
                    val response = lookupWithHeader(body, authHeader)
                    assertThat(response.statusCode()).isEqualTo(401)
                    assertThat(lookupContract.problemErrors(response.body())).isEmpty()
                    assertThat(json(response)["code"].asString()).isEqualTo("AUTH_UNAUTHENTICATED")
                    assertThat(response.headers().firstValue("WWW-Authenticate")).contains("Bearer")
                }

                val now = Instant.now().epochSecond
                val invalidTokens =
                    listOf(
                        serviceToken("svc-community", claims = mapOf("aud" to listOf("community-service"))),
                        serviceToken("svc-content", claims = mapOf("aud" to listOf("user-service"))),
                        serviceToken("svc-content", claims = mapOf("iss" to "https://wrong.issuer.test")),
                        serviceToken("svc-content", claims = mapOf("iat" to now - 700, "exp" to now - 120)),
                        MockIssuer.token(
                            "svc-content",
                            "social.relationship.internal:read",
                            user = false,
                            wrongSignature = true,
                        ),
                    )
                for (badToken in invalidTokens) {
                    val invalidResponse = lookup(body, badToken)
                    assertThat(invalidResponse.statusCode()).isEqualTo(401)
                    assertThat(lookupContract.problemErrors(invalidResponse.body())).isEmpty()
                    assertThat(json(invalidResponse)["code"].asString()).isEqualTo("AUTH_UNAUTHENTICATED")
                    assertThat(invalidResponse.headers().firstValue("WWW-Authenticate"))
                        .contains("""Bearer error="invalid_token"""")
                }
            }

            @Test
            fun `lookup rejects insufficient scope, user tokens, and disallowed clients`() {
                val viewer = user()
                val body = lookupBody(viewer, listOf(user()))

                for (clientId in listOf("svc-content", "svc-community")) {
                    val missingScope = lookup(body, serviceToken(clientId, scope = "social.relationship:read"))
                    assertThat(missingScope.statusCode()).isEqualTo(403)
                    assertThat(lookupContract.problemErrors(missingScope.body())).isEmpty()
                    assertThat(json(missingScope)["code"].asString()).isEqualTo("AUTH_INSUFFICIENT_SCOPE")
                    assertThat(missingScope.headers().firstValue("WWW-Authenticate"))
                        .contains("""Bearer error="insufficient_scope", scope="social.relationship.internal:read"""")
                }

                val userTokenWrongScope = MockIssuer.token(viewer.toString(), "social.relationship:read", user = true)
                val userWrongScope = lookup(body, userTokenWrongScope)
                assertThat(userWrongScope.statusCode()).isEqualTo(403)
                assertThat(lookupContract.problemErrors(userWrongScope.body())).isEmpty()
                assertThat(json(userWrongScope)["code"].asString()).isEqualTo("AUTH_INSUFFICIENT_SCOPE")

                val forbiddenTokens =
                    listOf(
                        MockIssuer.token(viewer.toString(), "social.relationship.internal:read", user = true),
                        serviceToken("svc-reward"),
                        serviceToken("svc-community", claims = mapOf("client_id" to "svc-user")),
                        serviceToken("svc-community", claims = mapOf("sid" to "session")),
                        serviceToken("svc-content", claims = mapOf("roles" to listOf("USER"))),
                    )
                for (token in forbiddenTokens) {
                    val response = lookup(body, token)
                    assertThat(response.statusCode()).isEqualTo(403)
                    assertThat(lookupContract.problemErrors(response.body())).isEmpty()
                    assertThat(json(response)["code"].asString()).isEqualTo("AUTH_FORBIDDEN")
                    assertThat(response.headers().firstValue("WWW-Authenticate")).isEmpty()
                }
            }

            @Test
            fun `community service cannot use user relationship endpoints even with their scopes`() {
                val scopes = "social.relationship.internal:read social.relationship:read social.relationship:write"
                val token = serviceToken("svc-community", scope = scopes)
                for ((method, path) in listOf("GET" to "/following", "PUT" to "/following/${id()}")) {
                    val request =
                        HttpRequest
                            .newBuilder(URI("http://127.0.0.1:$port/api/v1/me$path"))
                            .timeout(Duration.ofSeconds(10))
                            .header("Authorization", "Bearer $token")
                            .method(method, HttpRequest.BodyPublishers.noBody())
                            .build()
                    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
                    assertThat(response.statusCode()).isEqualTo(403)
                    assertThat(json(response)["code"].asString()).isEqualTo("AUTH_FORBIDDEN")
                }
            }

            @Test
            fun `lookup validates batch limit, duplicates, UUID format, and unknown fields`() {
                val viewer = user()
                val author = user()
                val token = serviceToken("svc-content")
                val overLimit = lookupBody(viewer, List(101) { id() })
                val invalidBodies =
                    listOf(
                        lookupBody(viewer, emptyList()),
                        overLimit,
                        """{"viewerId":"$viewer","authorIds":["$author","$author"]}""",
                        """{"viewerId":"not-a-uuid","authorIds":["$author"]}""",
                        """{"viewerId":"$viewer","authorIds":["550e8400-e29b-41d4-a716-446655440000"]}""",
                        """{"viewerId":"$viewer","authorIds":["$author"],"extra":true}""",
                        """{"viewerId":"$viewer"}""",
                        "{invalid-json",
                    )

                for (payload in invalidBodies) {
                    val response = lookup(payload, token)
                    assertThat(response.statusCode()).describedAs(payload).isEqualTo(400)
                    assertThat(lookupContract.problemErrors(response.body())).describedAs(payload).isEmpty()
                    assertThat(json(response)["code"].asString()).describedAs(payload).isEqualTo("VALIDATION_FAILED")
                }
            }

            private fun serviceToken(
                clientId: String,
                scope: String = "social.relationship.internal:read",
                claims: Map<String, Any> = emptyMap(),
            ): String = MockIssuer.token(clientId, scope, user = false, overrides = claims)

            private fun lookupBody(
                viewerId: UUID,
                authorIds: List<UUID>,
            ): String =
                mapper.writeValueAsString(
                    mapOf("viewerId" to viewerId.toString(), "authorIds" to authorIds.map(UUID::toString)),
                )

            private fun lookup(
                body: String,
                token: String?,
            ): HttpResponse<String> = lookupWithHeader(body, token?.let { "Bearer $it" })

            private fun lookupWithHeader(
                body: String,
                authorization: String?,
            ): HttpResponse<String> {
                val request =
                    HttpRequest
                        .newBuilder(URI("http://127.0.0.1:$port/api/v1/internal/relationships/lookup"))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                authorization?.let { request.header("Authorization", it) }
                return client.send(
                    request.POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            }

            private fun outboxCount(): Int =
                db
                    .sql("SELECT count(*) FROM relationship_outbox")
                    .query(Int::class.java)
                    .single()
        }

        @Suppress("UNCHECKED_CAST")
        private fun mockKafka(): KafkaTemplate<String, String> {
            val template = Mockito.mock(KafkaTemplate::class.java)
            return template as KafkaTemplate<String, String>
        }

        private fun outboxByUser(user: UUID): List<JsonNode> =
            db
                .sql(
                    """
                    SELECT payload FROM relationship_outbox
                    WHERE payload LIKE :user
                    ORDER BY sequence_number
                    """.trimIndent(),
                ).param("user", "%$user%")
                .query(String::class.java)
                .list()
                .map { row ->
                    val payload = requireNotNull(row)
                    assertThat(eventContract.errors(payload)).describedAs(payload).isEmpty()
                    mapper.readTree(payload)
                }

        private fun id(): UUID = ids.next()

        private fun user(): UUID = id().also(knownUsers::record)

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
