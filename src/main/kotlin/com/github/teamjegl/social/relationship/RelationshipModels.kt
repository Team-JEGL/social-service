package com.github.teamjegl.social.relationship

import java.time.Instant
import java.util.Base64
import java.util.UUID

data class Block(
    val blockId: UUID,
    val blockerId: UUID,
    val blockedId: UUID,
    val createdAt: Instant,
)

data class Mute(
    val userId: UUID,
    val mutedUserId: UUID,
    val createdAt: Instant,
)

data class RelationshipStatus(
    val userId: UUID,
    val outgoing: String,
    val incoming: String,
    val mutual: Boolean,
    val blocking: Boolean,
    val muting: Boolean,
)

const val MAX_LOOKUP_AUTHORS = 100

data class RelationshipLookupRequest(
    val viewerId: UUID,
    val authorIds: List<UUID>,
) {
    init {
        if (authorIds.size !in 1..MAX_LOOKUP_AUTHORS || authorIds.toSet().size != authorIds.size) {
            throw RelationshipFailure(400, "VALIDATION_FAILED")
        }
    }
}

data class RelationshipLookupItem(
    val authorId: UUID,
    val following: Boolean,
    val blocked: Boolean,
)

data class RelationshipLookupResponse(
    val items: List<RelationshipLookupItem>,
)

data class RelationshipLookupHits(
    val following: Set<UUID>,
    val blocked: Set<UUID>,
)

data class RelationshipPage<T>(
    val items: List<T>,
    val nextCursor: String?,
    val hasNext: Boolean,
)

class RelationshipFailure(
    val status: Int,
    val code: String,
) : RuntimeException(code)

data class PagePosition(
    val createdAt: Instant,
    val id: UUID,
)

private const val MAX_CURSOR_LENGTH = 512

class PageRequest(
    val limit: Int,
    cursor: String?,
) {
    val before: PagePosition? = cursor?.let(::decode)

    init {
        if (limit !in 1..100) throw RelationshipFailure(400, "VALIDATION_FAILED")
    }

    fun <T> page(
        rows: List<T>,
        position: (T) -> PagePosition,
    ): RelationshipPage<T> {
        val items = rows.take(limit)
        val hasNext = rows.size > limit
        val nextCursor = if (hasNext) encode(position(items.last())) else null
        return RelationshipPage(items, nextCursor, hasNext)
    }

    private fun encode(position: PagePosition): String =
        Base64
            .getUrlEncoder()
            .withoutPadding()
            .encodeToString("${position.createdAt}/${position.id}".toByteArray(Charsets.UTF_8))

    private fun decode(cursor: String): PagePosition =
        runCatching {
            require(cursor.length in 1..MAX_CURSOR_LENGTH)
            val (createdAt, id) = String(Base64.getUrlDecoder().decode(cursor), Charsets.UTF_8).split('/', limit = 2)
            PagePosition(Instant.parse(createdAt), parseUserId(id)).also {
                require(encode(it) == cursor)
            }
        }.getOrElse { throw RelationshipFailure(400, "PAGINATION_CURSOR_INVALID") }
}

private val uuid7 = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

fun isUuid7(value: String?) = value != null && uuid7.matches(value)

fun parseUserId(value: String?): UUID {
    if (value == null || !isUuid7(value)) throw RelationshipFailure(400, "VALIDATION_FAILED")
    return UUID.fromString(value)
}
