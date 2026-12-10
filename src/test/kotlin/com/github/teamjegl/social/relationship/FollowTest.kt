package com.github.teamjegl.social.relationship

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class FollowTest {
    private val id = UUID.fromString("01a22161-fe80-7000-8000-00000000f001")
    private val follower = UUID.fromString("01a22161-fe80-7000-8000-00000000a001")
    private val followee = UUID.fromString("01a22161-fe80-7000-8000-00000000a002")
    private val createdAt = Instant.parse("2026-11-29T08:00:00Z")

    @Test
    fun `public account activates immediately`() {
        val follow = Follow.start(id, follower, followee, createdAt, privateAccount = false)

        assertThat(follow.state).isEqualTo(FollowState.ACTIVE)
        assertThat(follow.activatedAt).isEqualTo(createdAt)
        assertThat(follow.withReverse(FollowState.REQUESTED).mutual).isFalse()
        assertThat(follow.withReverse(FollowState.ACTIVE).mutual).isTrue()
    }

    @Test
    fun `private account requires explicit approval`() {
        val request = Follow.start(id, follower, followee, createdAt, privateAccount = true)

        assertThat(request.state).isEqualTo(FollowState.REQUESTED)
        assertThat(request.activatedAt).isNull()
        assertThat(request.withReverse(FollowState.ACTIVE).mutual).isFalse()

        val approvedAt = createdAt.plusSeconds(60)
        val active = request.approve(approvedAt)

        assertThat(active).isEqualTo(request.copy(state = FollowState.ACTIVE, activatedAt = approvedAt))
        assertThat(active.approve(approvedAt.plusSeconds(60))).isSameAs(active)
    }
}
