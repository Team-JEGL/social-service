package com.github.teamjegl.social.event

import com.github.teamjegl.social.event.RelationshipOutbox.Companion.BLOCK_CREATED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.BLOCK_DELETED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_CREATED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_DELETED
import com.github.teamjegl.social.event.RelationshipOutbox.Companion.FOLLOW_REQUESTED
import java.time.Instant
import java.util.UUID

@Suppress("LongParameterList")
internal data class RelationshipEvent(
    val type: String,
    val actorId: UUID,
    val targetId: UUID,
    val at: Instant,
    val aggregateId: UUID,
    val version: Long,
    val reason: String? = null,
    val previousState: String? = null,
    val causationId: UUID? = null,
    val mutual: Boolean? = null,
    val via: String? = null,
) {
    private val block = type == BLOCK_CREATED || type == BLOCK_DELETED

    init {
        require(version > 0) { "Relationship event version must be positive" }
        val identifiers = listOfNotNull(aggregateId, actorId, targetId, causationId)
        require(identifiers.all { it.version() == 7 && it.variant() == 2 }) {
            "Relationship event IDs must be RFC 9562 UUIDv7"
        }
    }

    fun envelope(id: UUID): Map<String, Any> =
        buildMap {
            put("specversion", "1.0")
            put("id", id.toString())
            put("source", "/social-service")
            put("type", type)
            val subjectType = if (block) "block" else "relationship"
            put("subject", "$subjectType/$aggregateId")
            put("time", at.toString())
            put("datacontenttype", "application/json")
            put("dataschema", "urn:team-jegl:contracts:social-service:event:$type")
            put("partitionkey", aggregateId.toString())
            put("correlationid", (causationId ?: id).toString())
            causationId?.let { put("causationid", it.toString()) }
            put("data", payload())
        }

    private fun payload(): Map<String, Any> =
        buildMap {
            put("version", version)
            if (block) {
                put("blockId", aggregateId.toString())
                put("blockerId", actorId.toString())
                put("blockedId", targetId.toString())
            } else {
                put("relationshipId", aggregateId.toString())
                put("followerId", actorId.toString())
                put("followeeId", targetId.toString())
            }
            when (type) {
                FOLLOW_REQUESTED -> {
                    put("requestedAt", at.toString())
                }

                FOLLOW_CREATED -> {
                    require(via in followSources) { "follow-created requires a valid via" }
                    put("via", requireNotNull(via))
                    put("mutual", requireNotNull(mutual))
                    put("activatedAt", at.toString())
                }

                FOLLOW_DELETED -> {
                    putAll(deletion())
                }

                BLOCK_CREATED -> {
                    put("createdAt", at.toString())
                }

                BLOCK_DELETED -> {
                    put("deletedAt", at.toString())
                }

                else -> {
                    error("Unsupported relationship event: $type")
                }
            }
        }

    private fun deletion(): Map<String, String> {
        require(previousState in followStates) { "follow-deleted requires a valid previousState" }
        require(reason in deletionReasons) { "follow-deleted requires a valid reason" }
        // BLOCKED is internal contract data. Consumers must suppress notifications for it.
        require(reason != "BLOCKED" || causationId != null) { "BLOCKED requires the block-created event ID" }
        return mapOf(
            "previousState" to requireNotNull(previousState),
            "reason" to requireNotNull(reason),
            "deletedAt" to at.toString(),
        )
    }

    companion object {
        private val followSources = setOf("DIRECT", "REQUEST_APPROVED")
        private val followStates = setOf("REQUESTED", "ACTIVE")
        private val deletionReasons =
            setOf("UNFOLLOWED", "REQUEST_CANCELLED", "REQUEST_REJECTED", "REMOVED_BY_FOLLOWEE", "BLOCKED")
    }
}
