package com.github.teamjegl.social.relationship

import com.github.teamjegl.common.core.UuidV7Generator
import com.github.teamjegl.social.event.RelationshipOutbox
import com.github.teamjegl.social.profile.KnownUsers
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`

class RelationshipLookupTest {
    private val ids = UuidV7Generator()

    @Test
    fun `request validates non-empty unique author IDs up to 100`() {
        val viewer = ids.next()
        val hundred = List(MAX_LOOKUP_AUTHORS) { ids.next() }
        assertThat(RelationshipLookupRequest(viewer, hundred).authorIds).hasSize(MAX_LOOKUP_AUTHORS)

        assertValidationFailed { RelationshipLookupRequest(viewer, emptyList()) }
        assertValidationFailed { RelationshipLookupRequest(viewer, List(MAX_LOOKUP_AUTHORS + 1) { ids.next() }) }

        val dup = ids.next()
        assertValidationFailed { RelationshipLookupRequest(viewer, listOf(dup, ids.next(), dup)) }
    }

    @Test
    fun `service batches lookup in one store call and preserves request order and invariants`() {
        val store = mock(RelationshipStore::class.java)
        val settings = mock(SocialSettingsStore::class.java)
        val knownUsers = mock(KnownUsers::class.java)
        val outbox = mock(RelationshipOutbox::class.java)
        val service = RelationshipService(store, settings, knownUsers, outbox)

        val viewer = ids.next()
        val followed = ids.next()
        val blocked = ids.next()
        val conflicted = ids.next()
        val filler = List(MAX_LOOKUP_AUTHORS - 4) { ids.next() }
        val authors = listOf(blocked, viewer, followed, conflicted) + filler

        `when`(store.lookup(viewer, authors)).thenReturn(
            RelationshipLookupHits(
                following = setOf(viewer, followed, conflicted),
                blocked = setOf(viewer, blocked, conflicted),
            ),
        )

        val response = service.lookup(RelationshipLookupRequest(viewer, authors))

        assertThat(response.items).hasSize(MAX_LOOKUP_AUTHORS)
        assertThat(response.items.map { it.authorId }).containsExactlyElementsOf(authors)
        assertThat(response.items[0]).isEqualTo(RelationshipLookupItem(blocked, following = false, blocked = true))
        assertThat(response.items[1]).isEqualTo(RelationshipLookupItem(viewer, following = false, blocked = false))
        assertThat(response.items[2]).isEqualTo(RelationshipLookupItem(followed, following = true, blocked = false))
        assertThat(response.items[3]).isEqualTo(RelationshipLookupItem(conflicted, following = false, blocked = true))
        assertThat(response.items.drop(4)).allMatch { !it.following && !it.blocked }

        verify(store, times(1)).lookup(viewer, authors)
        verifyNoInteractions(settings, knownUsers, outbox)
    }

    private fun assertValidationFailed(block: () -> Unit) {
        assertThatThrownBy(block)
            .isInstanceOf(RelationshipFailure::class.java)
            .extracting("status", "code")
            .containsExactly(400, "VALIDATION_FAILED")
    }
}
