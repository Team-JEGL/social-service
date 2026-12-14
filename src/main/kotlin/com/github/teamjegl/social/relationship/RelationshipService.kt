package com.github.teamjegl.social.relationship

import com.github.teamjegl.social.event.RelationshipOutbox
import com.github.teamjegl.social.profile.KnownUsers
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Isolation
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

@Suppress("TooManyFunctions")
@Service
@Transactional
class RelationshipService(
    private val store: RelationshipStore,
    private val settings: SocialSettingsStore,
    private val knownUsers: KnownUsers,
    private val outbox: RelationshipOutbox,
) {
    fun follow(
        owner: UUID,
        target: UUID,
    ): Follow {
        validatePair(owner, target)
        store.lockPair(owner, target)
        requireUnblocked(owner, target)
        store.follow(owner, target)?.let { return it }
        requireKnownUser(target)
        val relationshipId = store.relationshipId(owner, target) ?: store.newId()
        val privateAccount = settings.get(target).followApproval == FollowApproval.PRIVATE
        val follow =
            Follow
                .start(relationshipId, owner, target, now(), privateAccount)
                .withReverse(store.follow(target, owner)?.state)
        store.save(follow)
        publishFollow(follow, "DIRECT")
        return follow
    }

    fun approve(
        owner: UUID,
        requester: UUID,
    ): Follow {
        store.lockPair(owner, requester)
        requireUnblocked(owner, requester)
        val follow =
            store.follow(requester, owner)
                ?: throw RelationshipFailure(404, "SOCIAL_FOLLOW_REQUEST_NOT_FOUND")
        if (follow.state == FollowState.ACTIVE) return follow
        val active = follow.approve(now()).withReverse(store.follow(owner, requester)?.state)
        store.save(active)
        publishFollow(active, "REQUEST_APPROVED")
        return active
    }

    fun unfollow(
        owner: UUID,
        target: UUID,
    ) {
        store.lockPair(owner, target)
        val follow = store.follow(owner, target) ?: return
        val reason = if (follow.state == FollowState.ACTIVE) "UNFOLLOWED" else "REQUEST_CANCELLED"
        deleteFollow(follow, now(), reason)
    }

    fun removeFollower(
        owner: UUID,
        follower: UUID,
    ) {
        store.lockPair(owner, follower)
        store
            .follow(follower, owner)
            ?.takeIf { it.state == FollowState.ACTIVE }
            ?.let { deleteFollow(it, now(), "REMOVED_BY_FOLLOWEE") }
    }

    fun reject(
        owner: UUID,
        requester: UUID,
    ) {
        store.lockPair(owner, requester)
        store
            .follow(requester, owner)
            ?.takeIf { it.state == FollowState.REQUESTED }
            ?.let { deleteFollow(it, now(), "REQUEST_REJECTED") }
    }

    fun block(
        owner: UUID,
        target: UUID,
    ): Block {
        validatePair(owner, target)
        store.lockPair(owner, target)
        store.block(owner, target)?.let { return it }
        requireKnownUser(target)
        val block = Block(store.newId(), owner, target, now())
        store.add(block)
        val eventId =
            outbox.append(
                RelationshipOutbox.BLOCK_CREATED,
                owner,
                target,
                block.createdAt,
                aggregateId = block.blockId,
            )
        store.follow(owner, target)?.let { deleteFollow(it, block.createdAt, "BLOCKED", eventId) }
        store.follow(target, owner)?.let { deleteFollow(it, block.createdAt, "BLOCKED", eventId) }
        return block
    }

    fun unblock(
        owner: UUID,
        target: UUID,
    ) {
        store.lockPair(owner, target)
        val block = store.block(owner, target) ?: return
        store.removeBlock(owner, target)
        outbox.append(RelationshipOutbox.BLOCK_DELETED, owner, target, now(), aggregateId = block.blockId)
    }

    fun mute(
        owner: UUID,
        target: UUID,
    ): Mute {
        validatePair(owner, target)
        store.lockPair(owner, target)
        store.mute(owner, target)?.let { return it }
        requireKnownUser(target)
        return Mute(owner, target, now()).also(store::add)
    }

    fun unmute(
        owner: UUID,
        target: UUID,
    ) {
        store.lockPair(owner, target)
        store.removeMute(owner, target)
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    fun status(
        owner: UUID,
        target: UUID,
    ): RelationshipStatus {
        validatePair(owner, target)
        val outgoing = store.follow(owner, target)
        val incoming = store.follow(target, owner)
        return RelationshipStatus(
            target,
            outgoing?.state?.name ?: "NONE",
            incoming?.state?.name ?: "NONE",
            outgoing?.mutual == true,
            store.block(owner, target) != null,
            store.mute(owner, target) != null,
        )
    }

    @Transactional(readOnly = true)
    fun following(
        owner: UUID,
        state: FollowState?,
        request: PageRequest,
    ) = store.follows(owner, true, state, request)

    @Transactional(readOnly = true)
    fun followers(
        owner: UUID,
        request: PageRequest,
    ) = store.follows(owner, false, FollowState.ACTIVE, request)

    @Transactional(readOnly = true)
    fun requests(
        owner: UUID,
        request: PageRequest,
    ) = store.follows(owner, false, FollowState.REQUESTED, request)

    @Transactional(readOnly = true)
    fun blocks(
        owner: UUID,
        request: PageRequest,
    ) = store.blocks(owner, request)

    @Transactional(readOnly = true)
    fun mutes(
        owner: UUID,
        request: PageRequest,
    ) = store.mutes(owner, request)

    @Transactional(readOnly = true)
    fun lookup(request: RelationshipLookupRequest): RelationshipLookupResponse {
        val hits = store.lookup(request.viewerId, request.authorIds)
        val items =
            request.authorIds.map { authorId ->
                val blocked = authorId != request.viewerId && authorId in hits.blocked
                val following = authorId != request.viewerId && !blocked && authorId in hits.following
                RelationshipLookupItem(authorId, following, blocked)
            }
        return RelationshipLookupResponse(items)
    }

    private fun publishFollow(
        follow: Follow,
        via: String,
    ) {
        val activatedAt = follow.activatedAt
        outbox.append(
            if (activatedAt == null) RelationshipOutbox.FOLLOW_REQUESTED else RelationshipOutbox.FOLLOW_CREATED,
            follow.followerId,
            follow.followeeId,
            activatedAt ?: follow.createdAt,
            aggregateId = follow.relationshipId,
            mutual = activatedAt?.let { follow.mutual },
            via = activatedAt?.let { via },
        )
    }

    private fun deleteFollow(
        follow: Follow,
        at: Instant,
        reason: String,
        causationId: UUID? = null,
    ) {
        store.deactivate(follow)
        outbox.append(
            RelationshipOutbox.FOLLOW_DELETED,
            follow.followerId,
            follow.followeeId,
            at,
            reason = reason,
            aggregateId = follow.relationshipId,
            previousState = follow.state.name,
            causationId = causationId,
        )
    }

    private fun validatePair(
        owner: UUID,
        target: UUID,
    ) {
        if (owner == target) throw RelationshipFailure(400, "SOCIAL_SELF_RELATION_NOT_ALLOWED")
    }

    private fun requireUnblocked(
        owner: UUID,
        target: UUID,
    ) {
        if (store.block(owner, target) != null || store.block(target, owner) != null) {
            throw RelationshipFailure(409, "SOCIAL_RELATIONSHIP_BLOCKED")
        }
    }

    private fun requireKnownUser(target: UUID) {
        if (!knownUsers.exists(target)) throw RelationshipFailure(404, "SOCIAL_USER_NOT_FOUND")
    }

    private fun now() = Instant.now().truncatedTo(ChronoUnit.MICROS)
}
