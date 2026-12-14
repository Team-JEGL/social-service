package com.github.teamjegl.social.web

import com.github.teamjegl.social.relationship.MAX_LOOKUP_AUTHORS
import com.github.teamjegl.social.relationship.RelationshipFailure
import com.github.teamjegl.social.relationship.RelationshipLookupRequest
import com.github.teamjegl.social.relationship.RelationshipLookupResponse
import com.github.teamjegl.social.relationship.RelationshipService
import com.github.teamjegl.social.relationship.parseUserId
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode

@RestController
@RequestMapping("/api/v1/internal/relationships")
class InternalRelationshipController(
    private val relationships: RelationshipService,
) {
    @PostMapping(
        "/lookup",
        consumes = [MediaType.APPLICATION_JSON_VALUE],
        produces = [MediaType.APPLICATION_JSON_VALUE],
    )
    fun lookup(
        @RequestBody body: JsonNode,
    ): RelationshipLookupResponse = relationships.lookup(parseLookupRequest(body))
}

internal fun parseLookupRequest(body: JsonNode): RelationshipLookupRequest {
    val viewerNode = body.takeIf { it.isObject && it.size() == 2 }?.get("viewerId")
    val authorsNode = body.takeIf { it.isObject && it.size() == 2 }?.get("authorIds")
    if (viewerNode?.isString != true || authorsNode?.isArray != true || authorsNode.size() !in 1..MAX_LOOKUP_AUTHORS) {
        throw RelationshipFailure(400, "VALIDATION_FAILED")
    }
    val viewerId = parseUserId(viewerNode.asString())
    val authorIds =
        buildList(authorsNode.size()) {
            for (element in authorsNode) {
                add(parseUserId(element.takeIf(JsonNode::isString)?.asString()))
            }
        }
    return RelationshipLookupRequest(viewerId, authorIds)
}
