package com.github.teamjegl.social.profile

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.config.ContainerPostProcessor
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.stereotype.Component
import org.springframework.util.backoff.FixedBackOff
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.UUID

private const val PROFILE_TOPIC = "user.profile.events"
private const val PROFILE_CREATED = "user.profile.created.v1"
private const val PROFILE_UPDATED = "user.profile.updated.v1"
private const val RETRY_DELAY_MILLIS = 1_000L
private val uuidV7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

@Component
@ConditionalOnProperty(prefix = "social.profile", name = ["enabled"], havingValue = "true", matchIfMissing = true)
class ProfileConsumer(
    private val knownUsers: KnownUsers,
    json: JsonMapper,
) {
    private val reader =
        json.reader().with(
            DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY,
        )

    @KafkaListener(
        topics = [PROFILE_TOPIC],
        groupId = "social-service-profile",
        properties = ["auto.offset.reset=earliest"],
        containerPostProcessor = "projectionRetry",
    )
    fun receive(record: ConsumerRecord<String, String>) {
        val body = record.value() ?: return
        val event = parse(body) ?: return
        projectedUser(event, record.key())?.let(knownUsers::record)
    }

    private fun projectedUser(
        event: JsonNode,
        key: String?,
    ): UUID? {
        val type = event.text("type")
        val timestampField =
            when (type) {
                PROFILE_CREATED -> "createdAt"
                PROFILE_UPDATED -> "updatedAt"
                else -> return null
            }
        val data = event.path("data")
        val userId = data.text("userId")
        val valid =
            validEnvelope(event, type) && validUser(event, userId, key) && validTimestamp(event, data, timestampField)
        return if (valid) UUID.fromString(userId) else null
    }

    private fun parse(body: String): JsonNode? =
        try {
            reader.readTree(body)
        } catch (_: JacksonException) {
            null
        }

    private fun validUser(
        event: JsonNode,
        userId: String,
        key: String?,
    ): Boolean =
        uuidV7.matches(userId) && key == userId &&
            event.text("partitionkey") == userId && event.text("subject") == "profile/$userId"

    private fun validEnvelope(
        event: JsonNode,
        type: String,
    ): Boolean =
        event.text("source") == "/user-service" && event.text("specversion") == "1.0" &&
            event.text("datacontenttype") == "application/json" &&
            event.text("dataschema") == "urn:team-jegl:contracts:user-service:event:$type" &&
            uuidV7.matches(event.text("id")) && uuidV7.matches(event.text("correlationid")) &&
            (type != PROFILE_CREATED || uuidV7.matches(event.text("causationid")))

    private fun validTimestamp(
        event: JsonNode,
        data: JsonNode,
        field: String,
    ): Boolean {
        val time = event.text("time")
        if (!time.endsWith('Z') || time != data.text(field)) return false
        return try {
            Instant.parse(time)
            true
        } catch (_: DateTimeParseException) {
            false
        }
    }

    private fun JsonNode.text(field: String): String = path(field).stringValue("")
}

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "social.profile", name = ["enabled"], havingValue = "true", matchIfMissing = true)
class ProfileConsumerConfiguration {
    @Bean
    fun projectionRetry(): ContainerPostProcessor<String, String, ConcurrentMessageListenerContainer<String, String>> =
        ContainerPostProcessor { container ->
            // A database outage must not advance the offset past an unprojected user.
            val backOff = FixedBackOff(RETRY_DELAY_MILLIS, FixedBackOff.UNLIMITED_ATTEMPTS)
            container.commonErrorHandler = DefaultErrorHandler(backOff)
        }
}
