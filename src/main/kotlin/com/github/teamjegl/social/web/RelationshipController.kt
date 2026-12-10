package com.github.teamjegl.social.web

import com.github.teamjegl.social.relationship.FollowApproval
import com.github.teamjegl.social.relationship.FollowState
import com.github.teamjegl.social.relationship.PageRequest
import com.github.teamjegl.social.relationship.RelationshipFailure
import com.github.teamjegl.social.relationship.RelationshipService
import com.github.teamjegl.social.relationship.SocialSettings
import com.github.teamjegl.social.relationship.SocialSettingsStore
import com.github.teamjegl.social.relationship.parseUserId
import org.springframework.http.HttpStatus
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode

@Suppress("TooManyFunctions")
@RestController
@RequestMapping("/api/v1/me")
class RelationshipController(
    private val relationships: RelationshipService,
    private val settings: SocialSettingsStore,
) {
    @PutMapping("/following/{userId}")
    fun follow(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.follow(owner(jwt), parseUserId(userId))

    @DeleteMapping("/following/{userId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    fun unfollow(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.unfollow(owner(jwt), parseUserId(userId))

    @GetMapping("/following")
    fun following(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) state: FollowState?,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = relationships.following(owner(jwt), state, PageRequest(limit, cursor))

    @GetMapping("/followers")
    fun followers(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = relationships.followers(owner(jwt), PageRequest(limit, cursor))

    @DeleteMapping("/followers/{userId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    fun removeFollower(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.removeFollower(owner(jwt), parseUserId(userId))

    @GetMapping("/follow-requests")
    fun requests(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = relationships.requests(owner(jwt), PageRequest(limit, cursor))

    @PostMapping("/follow-requests/{userId}/approval")
    fun approve(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.approve(owner(jwt), parseUserId(userId))

    @DeleteMapping("/follow-requests/{userId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    fun reject(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.reject(owner(jwt), parseUserId(userId))

    @GetMapping("/relationships/{userId}")
    fun status(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.status(owner(jwt), parseUserId(userId))

    @GetMapping("/blocks")
    fun blocks(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = relationships.blocks(owner(jwt), PageRequest(limit, cursor))

    @PutMapping("/blocks/{userId}")
    fun block(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.block(owner(jwt), parseUserId(userId))

    @DeleteMapping("/blocks/{userId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    fun unblock(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.unblock(owner(jwt), parseUserId(userId))

    @GetMapping("/mutes")
    fun mutes(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ) = relationships.mutes(owner(jwt), PageRequest(limit, cursor))

    @PutMapping("/mutes/{userId}")
    fun mute(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.mute(owner(jwt), parseUserId(userId))

    @DeleteMapping("/mutes/{userId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    fun unmute(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: String,
    ) = relationships.unmute(owner(jwt), parseUserId(userId))

    @GetMapping("/social-settings")
    fun getSettings(
        @AuthenticationPrincipal jwt: Jwt,
    ) = settings.get(owner(jwt))

    @PatchMapping("/social-settings", consumes = ["application/merge-patch+json"])
    fun updateSettings(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestBody body: JsonNode,
    ): SocialSettings {
        val value = body.get("followApproval")
        if (!body.isObject || body.size() != 1 || value?.isString != true) {
            throw RelationshipFailure(400, "VALIDATION_FAILED")
        }
        val approval =
            FollowApproval.entries.find { it.name == value.asString() }
                ?: throw RelationshipFailure(400, "VALIDATION_FAILED")
        return settings.update(owner(jwt), approval)
    }

    private fun owner(jwt: Jwt) = parseUserId(jwt.subject)
}
