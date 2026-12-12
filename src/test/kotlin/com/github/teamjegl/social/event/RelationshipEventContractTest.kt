package com.github.teamjegl.social.event

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.BLOCK_CREATED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.BLOCK_DELETED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_CREATED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_DELETED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_REQUESTED
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatIllegalArgumentException
import org.junit.jupiter.api.Test
import tools.jackson.databind.json.JsonMapper
import java.io.File
import java.time.Instant
import java.util.UUID

class RelationshipEventContractTest {
    private val json = ObjectMapper()
    private val producer = JsonMapper.builder().build()
    private val types = listOf(FOLLOW_REQUESTED, FOLLOW_CREATED, FOLLOW_DELETED, BLOCK_CREATED, BLOCK_DELETED)
    private val contract = RelationshipEventContract()

    @Test
    fun `upstream examples have their declared validity`() {
        val v1Types = types.map { it.removeSuffix(".v2") + ".v1" }
        val groupV2Types =
            listOf("invitation-created", "member-joined", "member-left", "role-changed")
                .map { "social.group.$it.v2" }
        (v1Types + types + groupV2Types).forEach { type ->
            val examples = File("contracts/events/examples/$type").listFiles().orEmpty()
            assertThat(examples.map(File::getName)).contains("valid-basic.json")
            examples.forEach { example ->
                assertThat(contract.errors(type, json.readTree(example)).isEmpty())
                    .describedAs(example.path)
                    .isEqualTo(example.name.startsWith("valid-"))
            }
        }
    }

    @Test
    fun `all five event payloads and the Kafka key match the contract`() {
        types.forEach { type ->
            val expected = json.readTree(File("contracts/events/examples/$type/valid-basic.json"))
            val data = expected.path("data")
            val key = expected.path("partitionkey").asText()
            val block = type == BLOCK_CREATED || type == BLOCK_DELETED
            val input =
                RelationshipEvent(
                    type,
                    UUID.fromString(data.path(if (block) "blockerId" else "followerId").asText()),
                    UUID.fromString(data.path(if (block) "blockedId" else "followeeId").asText()),
                    Instant.parse(expected.path("time").asText()),
                    UUID.fromString(key),
                    version = data.path("version").longValue(),
                    reason = data.path("reason").asText(null),
                    previousState = data.path("previousState").asText(null),
                    mutual = data.get("mutual")?.booleanValue(),
                    via = data.path("via").asText(null),
                )
            val actual = serialize(input, UUID.fromString(expected.path("id").asText()))
            assertThat(contract.errors(type, actual)).isEmpty()
            assertThat(actual.path("data")).isEqualTo(data)
            assertThat(actual.path("subject")).isEqualTo(expected.path("subject"))
            assertThat(actual.path("time")).isEqualTo(expected.path("time"))
            assertThat(actual.path("partitionkey").asText()).isEqualTo(key)
            assertThat(contract.schema(type).path("x-topic").asText()).isEqualTo(RELATIONSHIP_TOPIC)
        }
    }

    @Test
    fun `blocked follow deletion carries the block event ID as cause and correlation`() {
        val id = UUID.fromString("01a22161-fe80-7000-8000-0000000ee303")
        val cause = UUID.fromString("01a22161-fe80-7000-8000-0000000ee3ff")
        val event =
            RelationshipEvent(
                FOLLOW_DELETED,
                UUID.fromString("01a22161-fe80-7000-8000-00000000a003"),
                UUID.fromString("01a22161-fe80-7000-8000-00000000a001"),
                Instant.parse("2026-11-29T10:00:00Z"),
                UUID.fromString("01a22161-fe80-7000-8000-00000000f001"),
                version = 2,
                reason = "BLOCKED",
                previousState = "ACTIVE",
                causationId = cause,
            )

        val actual = serialize(event, id)
        assertThat(contract.errors(FOLLOW_DELETED, actual)).isEmpty()
        assertThat(actual.path("causationid").asText()).isEqualTo(cause.toString())
        assertThat(actual.path("correlationid").asText()).isEqualTo(cause.toString())
        assertThat(actual.at("/data/reason").asText()).isEqualTo("BLOCKED")
        assertThatIllegalArgumentException().isThrownBy { event.copy(causationId = null).envelope(id) }
    }

    private fun serialize(
        event: RelationshipEvent,
        id: UUID,
    ): JsonNode = json.readTree(producer.writeValueAsString(event.envelope(id)))
}

internal class RelationshipEventContract {
    private val json = ObjectMapper()
    private val registry =
        SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12) { builder ->
            val shared = listOf("cloudevent-envelope-1.1.0", "principal-ref-1.0.0").map { schema(it) }
            builder.schemas(shared.associate { it.path("\$id").asText() to it.toString() })
        }

    fun schema(name: String): JsonNode = json.readTree(File("contracts/events/schemas/$name.schema.json"))

    fun errors(payload: String): List<String> {
        val event = json.readTree(payload)
        return errors(event.path("type").asText(), event)
    }

    fun errors(
        type: String,
        event: JsonNode,
    ): List<String> {
        val definition = schema(type)
        val errors = registry.getSchema(definition).validate(event).map { it.toString() }
        val key = event.at(definition.path("x-partition-key").asText()).asText()
        // Draft 2020-12 cannot compare two instance values.
        if (event.path("partitionkey").asText() != key || event.path("subject").asText().substringAfter('/') != key) {
            return errors + "Payload aggregate ID must match partitionkey and subject"
        }
        return errors
    }
}
