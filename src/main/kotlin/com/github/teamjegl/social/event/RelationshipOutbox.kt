package com.github.teamjegl.social.event

import com.github.teamjegl.common.core.UuidV7Generator
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID

@Repository
class RelationshipOutbox(
    private val jdbc: JdbcClient,
    private val mapper: JsonMapper,
) {
    private val ids = UuidV7Generator()

    @Suppress("LongParameterList")
    @Transactional(propagation = Propagation.MANDATORY)
    fun append(
        type: String,
        actorId: UUID,
        targetId: UUID,
        at: Instant,
        reason: String? = null,
        aggregateId: UUID,
        previousState: String? = null,
        causationId: UUID? = null,
        mutual: Boolean? = null,
        via: String? = null,
    ): UUID {
        val id = ids.next()
        val event =
            RelationshipEvent(type, actorId, targetId, at, aggregateId, reason, previousState, causationId, mutual, via)
        jdbc
            .sql(
                """
                INSERT INTO relationship_outbox (id, partition_key, causation_id, payload, created_at)
                VALUES (:id, :key, :cause, :payload, :createdAt)
                """.trimIndent(),
            ).param("id", id)
            .param("key", aggregateId)
            .param("cause", causationId)
            .param("payload", mapper.writeValueAsString(event.envelope(id)))
            .param("createdAt", at.atOffset(ZoneOffset.UTC))
            .update()
        return id
    }

    companion object {
        const val FOLLOW_REQUESTED = "social.relationship.follow-requested.v1"
        const val FOLLOW_CREATED = "social.relationship.follow-created.v1"
        const val FOLLOW_DELETED = "social.relationship.follow-deleted.v1"
        const val BLOCK_CREATED = "social.relationship.block-created.v1"
        const val BLOCK_DELETED = "social.relationship.block-deleted.v1"
    }
}
