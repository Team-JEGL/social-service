package com.github.teamjegl.social.relationship

import com.github.teamjegl.common.core.UuidV7Generator
import org.springframework.jdbc.core.RowMapper
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

@Suppress("TooManyFunctions")
@Repository
class RelationshipStore(
    private val jdbc: JdbcClient,
) {
    fun lockPair(
        first: UUID,
        second: UUID,
    ) {
        // Both directions share a transaction lock, including when neither row exists.
        val pair = listOf(first.toString(), second.toString()).sorted().joinToString("/")
        jdbc
            .sql("SELECT pg_advisory_xact_lock(hashtextextended(:pair, 0))")
            .param("pair", pair)
            .query { _, _ -> Unit }
            .single()
    }

    private val ids = UuidV7Generator()

    fun newId(): UUID = ids.next()

    fun follow(
        follower: UUID,
        followee: UUID,
    ): Follow? =
        jdbc
            .sql(
                """
                SELECT f.*, EXISTS (
                    SELECT 1 FROM follow_relationship reverse
                    WHERE reverse.follower_id = f.followee_id AND reverse.followee_id = f.follower_id
                      AND reverse.state = 'ACTIVE'
                ) AS reverse_active
                FROM follow_relationship f
                WHERE f.follower_id = :owner AND f.followee_id = :target AND f.state IS NOT NULL
                """.trimIndent(),
            ).pair(follower, followee)
            .query(followMapper)
            .optional()
            .orElse(null)

    fun relationshipId(
        follower: UUID,
        followee: UUID,
    ): UUID? =
        jdbc
            .sql("SELECT relationship_id FROM follow_relationship WHERE follower_id = :owner AND followee_id = :target")
            .pair(follower, followee)
            .query(UUID::class.java)
            .optional()
            .orElse(null)

    fun save(follow: Follow) {
        jdbc
            .sql(
                """
                INSERT INTO follow_relationship (relationship_id, follower_id, followee_id, state, created_at, activated_at)
                VALUES (:id, :owner, :target, :state, :created, :activated)
                ON CONFLICT (follower_id, followee_id) DO UPDATE SET
                    state = EXCLUDED.state, created_at = EXCLUDED.created_at, activated_at = EXCLUDED.activated_at
                """.trimIndent(),
            ).pair(follow.followerId, follow.followeeId)
            .param("id", follow.relationshipId)
            .param("state", follow.state.name)
            .param("created", follow.createdAt.utc())
            .param("activated", follow.activatedAt?.utc())
            .update()
    }

    fun deactivate(follow: Follow) {
        jdbc
            .sql("UPDATE follow_relationship SET state = NULL, activated_at = NULL WHERE relationship_id = :id")
            .param("id", follow.relationshipId)
            .update()
    }

    fun follows(
        owner: UUID,
        outgoing: Boolean,
        state: FollowState?,
        request: PageRequest,
    ): RelationshipPage<Follow> {
        val ownerColumn = if (outgoing) "follower_id" else "followee_id"
        val stateFilter = if (state == null) "f.state IS NOT NULL" else "f.state = :state"
        val rows =
            jdbc
                .sql(
                    """
                    SELECT f.*, EXISTS (
                        SELECT 1 FROM follow_relationship reverse
                        WHERE reverse.follower_id = f.followee_id AND reverse.followee_id = f.follower_id
                          AND reverse.state = 'ACTIVE'
                    ) AS reverse_active
                    FROM follow_relationship f
                    WHERE f.$ownerColumn = :owner AND $stateFilter
                    ${window("f.created_at", "f.relationship_id", request)}
                    """.trimIndent(),
                ).param("owner", owner)
                .let { if (state == null) it else it.param("state", state.name) }
                .bindWindow(request)
                .query(followMapper)
                .list()
        return request.page(rows) { PagePosition(it.createdAt, it.relationshipId) }
    }

    fun block(
        owner: UUID,
        target: UUID,
    ): Block? =
        jdbc
            .sql("SELECT * FROM relationship_block WHERE blocker_id = :owner AND blocked_id = :target")
            .pair(owner, target)
            .query(blockMapper)
            .optional()
            .orElse(null)

    fun add(block: Block) {
        jdbc
            .sql(
                """
                INSERT INTO relationship_block (block_id, blocker_id, blocked_id, created_at)
                VALUES (:id, :owner, :target, :at)
                """.trimIndent(),
            ).pair(block.blockerId, block.blockedId)
            .param("id", block.blockId)
            .param("at", block.createdAt.utc())
            .update()
    }

    fun removeBlock(
        owner: UUID,
        target: UUID,
    ) {
        jdbc
            .sql("DELETE FROM relationship_block WHERE blocker_id = :owner AND blocked_id = :target")
            .pair(owner, target)
            .update()
    }

    fun blocks(
        owner: UUID,
        request: PageRequest,
    ): RelationshipPage<Block> {
        val window = window("created_at", "block_id", request)
        val rows =
            jdbc
                .sql("SELECT * FROM relationship_block WHERE blocker_id = :owner $window")
                .param("owner", owner)
                .bindWindow(request)
                .query(blockMapper)
                .list()
        return request.page(rows) { PagePosition(it.createdAt, it.blockId) }
    }

    fun mute(
        owner: UUID,
        target: UUID,
    ): Mute? =
        jdbc
            .sql("SELECT * FROM relationship_mute WHERE user_id = :owner AND muted_user_id = :target")
            .pair(owner, target)
            .query(muteMapper)
            .optional()
            .orElse(null)

    fun add(mute: Mute) {
        jdbc
            .sql("INSERT INTO relationship_mute (user_id, muted_user_id, created_at) VALUES (:owner, :target, :at)")
            .pair(mute.userId, mute.mutedUserId)
            .param("at", mute.createdAt.utc())
            .update()
    }

    fun removeMute(
        owner: UUID,
        target: UUID,
    ) {
        jdbc
            .sql("DELETE FROM relationship_mute WHERE user_id = :owner AND muted_user_id = :target")
            .pair(owner, target)
            .update()
    }

    fun mutes(
        owner: UUID,
        request: PageRequest,
    ): RelationshipPage<Mute> {
        val window = window("created_at", "muted_user_id", request)
        val rows =
            jdbc
                .sql("SELECT * FROM relationship_mute WHERE user_id = :owner $window")
                .param("owner", owner)
                .bindWindow(request)
                .query(muteMapper)
                .list()
        return request.page(rows) { PagePosition(it.createdAt, it.mutedUserId) }
    }

    fun lookup(
        viewerId: UUID,
        authorIds: List<UUID>,
    ): RelationshipLookupHits {
        if (authorIds.isEmpty()) return RelationshipLookupHits(emptySet(), emptySet())
        val rows =
            jdbc
                .sql(
                    """
                    SELECT followee_id AS author_id, 'FOLLOW' AS kind
                    FROM follow_relationship
                    WHERE follower_id = :viewerId AND followee_id IN (:authorIds) AND state = 'ACTIVE'
                    UNION ALL
                    SELECT blocked_id AS author_id, 'BLOCK' AS kind
                    FROM relationship_block
                    WHERE blocker_id = :viewerId AND blocked_id IN (:authorIds)
                    UNION ALL
                    SELECT blocker_id AS author_id, 'BLOCK' AS kind
                    FROM relationship_block
                    WHERE blocked_id = :viewerId AND blocker_id IN (:authorIds)
                    """.trimIndent(),
                ).param("viewerId", viewerId)
                .param("authorIds", authorIds)
                .query { row, _ -> row.uuid("author_id") to (row.getString("kind") == "FOLLOW") }
                .list()
        val following = HashSet<UUID>()
        val blocked = HashSet<UUID>()
        for ((authorId, isFollow) in rows) {
            if (isFollow) following += authorId else blocked += authorId
        }
        return RelationshipLookupHits(following, blocked)
    }

    private fun window(
        time: String,
        id: String,
        request: PageRequest,
    ): String {
        val before = if (request.before == null) "" else "AND ($time, $id) < (:before, :beforeId)"
        return "$before ORDER BY $time DESC, $id DESC LIMIT :size"
    }

    private fun JdbcClient.StatementSpec.bindWindow(request: PageRequest): JdbcClient.StatementSpec {
        param("size", request.limit + 1)
        request.before?.let { param("before", it.createdAt.utc()).param("beforeId", it.id) }
        return this
    }

    private fun JdbcClient.StatementSpec.pair(
        owner: UUID,
        target: UUID,
    ) = param("owner", owner).param("target", target)

    private fun Instant.utc() = atOffset(ZoneOffset.UTC)

    private fun ResultSet.uuid(column: String) = getObject(column, UUID::class.java)

    private fun ResultSet.instant(column: String): Instant? = getObject(column, OffsetDateTime::class.java)?.toInstant()

    private val followMapper =
        RowMapper { row, _ ->
            val state = FollowState.valueOf(row.getString("state"))
            Follow(
                row.uuid("relationship_id"),
                row.uuid("follower_id"),
                row.uuid("followee_id"),
                state,
                row.instant("created_at")!!,
                row.instant("activated_at"),
                state == FollowState.ACTIVE && row.getBoolean("reverse_active"),
            )
        }

    private val blockMapper =
        RowMapper { row, _ ->
            Block(row.uuid("block_id"), row.uuid("blocker_id"), row.uuid("blocked_id"), row.instant("created_at")!!)
        }

    private val muteMapper =
        RowMapper { row, _ ->
            Mute(row.uuid("user_id"), row.uuid("muted_user_id"), row.instant("created_at")!!)
        }
}
