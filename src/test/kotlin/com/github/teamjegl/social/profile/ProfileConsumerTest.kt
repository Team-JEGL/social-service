package com.github.teamjegl.social.profile

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

class ProfileConsumerTest {
    private val knownUsers = mock(KnownUsers::class.java)
    private val consumer = ProfileConsumer(knownUsers, JsonMapper.builder().build())

    @ParameterizedTest
    @ValueSource(strings = ["created", "updated"])
    fun `projects a producer event`(action: String) {
        receive(event(action))

        verify(knownUsers).record(UUID.fromString(USER_ID))
    }

    @Test
    fun `ignores tombstones invalid JSON trailing tokens and duplicate keys`() {
        receive(null)
        receive("null")
        receive("{")
        receive(event() + "{}")
        receive(event().replace("\"userId\":", "\"userId\":\"$USER_ID\",\"userId\":"))

        verifyNoInteractions(knownUsers)
    }

    @Test
    fun `ignores foreign sources unsupported versions and mismatched event schema`() {
        receive(event().replace("\"/user-service\"", "\"/auth-service\""))
        receive(event().replace("user.profile.created.v1", "user.profile.created.v2"))
        receive(event().replace("event:user.profile.created.v1", "event:user.profile.updated.v1"))

        verifyNoInteractions(knownUsers)
    }

    @Test
    fun `requires matching canonical user identity in the key envelope and data`() {
        receive(event(), null)
        receive(event(), EVENT_ID)
        receive(event().replace("profile/$USER_ID", "profile/$EVENT_ID"))
        receive(event().replace("\"partitionkey\":\"$USER_ID\"", "\"partitionkey\":\"$EVENT_ID\""))
        receive(event().replace("\"userId\":\"$USER_ID\"", "\"userId\":42"))
        val shortenedId = "1-2-7000-8000-3"
        receive(event().replace(USER_ID, shortenedId), shortenedId)

        verifyNoInteractions(knownUsers)
    }

    @Test
    fun `requires event metadata and matching timestamps`() {
        receive(event().replace("correlationid", "unrelated"))
        receive(event().replace("causationid", "unrelated"))
        receive(event().replace("createdAt", "updatedAt"))
        receive(event().replace(TIME, "invalidZ"))
        receive(event().replace("\"createdAt\":\"$TIME\"", "\"createdAt\":\"2026-01-02T03:04:05Z\""))

        verifyNoInteractions(knownUsers)
    }

    private fun receive(
        body: String?,
        key: String? = USER_ID,
    ) {
        consumer.receive(ConsumerRecord("user.profile.events", 0, 0L, key, body))
    }

    private fun event(action: String = "created"): String {
        val causation = if (action == "created") """"causationid":"$CAUSE_ID",""" else ""
        return """
            {
              "specversion":"1.0",
              "id":"$EVENT_ID",
              "source":"/user-service",
              "type":"user.profile.$action.v1",
              "subject":"profile/$USER_ID",
              "time":"$TIME",
              "datacontenttype":"application/json",
              "dataschema":"urn:team-jegl:contracts:user-service:event:user.profile.$action.v1",
              "partitionkey":"$USER_ID",
              "correlationid":"$CAUSE_ID",
              $causation
              "data":{"userId":"$USER_ID","${action}At":"$TIME"}
            }
            """.trimIndent()
    }

    companion object {
        private const val USER_ID = "019abcde-0000-7000-8000-000000000001"
        private const val EVENT_ID = "019abcde-0000-7000-8000-000000000002"
        private const val CAUSE_ID = "019abcde-0000-7000-8000-000000000003"
        private const val TIME = "2026-01-02T03:04:04Z"
    }
}
