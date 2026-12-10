package com.github.teamjegl.social.relationship

import java.time.Instant
import java.util.UUID

enum class FollowState { REQUESTED, ACTIVE }

data class Follow(
    val relationshipId: UUID,
    val followerId: UUID,
    val followeeId: UUID,
    val state: FollowState,
    val createdAt: Instant,
    val activatedAt: Instant?,
    val mutual: Boolean = false,
) {
    fun approve(at: Instant): Follow =
        if (state == FollowState.ACTIVE) this else copy(state = FollowState.ACTIVE, activatedAt = at)

    fun withReverse(reverse: FollowState?): Follow =
        copy(mutual = state == FollowState.ACTIVE && reverse == FollowState.ACTIVE)

    companion object {
        fun start(
            relationshipId: UUID,
            followerId: UUID,
            followeeId: UUID,
            at: Instant,
            privateAccount: Boolean,
        ): Follow =
            if (privateAccount) {
                Follow(relationshipId, followerId, followeeId, FollowState.REQUESTED, at, null)
            } else {
                Follow(relationshipId, followerId, followeeId, FollowState.ACTIVE, at, at)
            }
    }
}
