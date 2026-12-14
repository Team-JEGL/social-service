package com.github.teamjegl.social.web

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.networknt.schema.Schema
import com.networknt.schema.SchemaLocation
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion
import org.yaml.snakeyaml.Yaml
import java.io.File

internal class InternalLookupOpenApiContract {
    private val json = ObjectMapper()
    private val document: JsonNode =
        File("contracts/openapi/social-service.openapi.yaml").reader().use { reader ->
            json.valueToTree(Yaml().load<Any>(reader))
        }
    private val registry =
        SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12) { builder ->
            builder.schemas(mapOf(DOCUMENT_URI to document.toString()))
        }

    val operation: JsonNode =
        document.path("paths").path("/api/v1/internal/relationships/lookup").path("post")

    private val requestSchema: Schema =
        registry.getSchema(
            SchemaLocation.of(
                "$DOCUMENT_URI#/paths/~1api~1v1~1internal~1relationships~1lookup/post" +
                    "/requestBody/content/application~1json/schema",
            ),
        )

    private val responseSchema: Schema =
        registry.getSchema(
            SchemaLocation.of(
                "$DOCUMENT_URI#/paths/~1api~1v1~1internal~1relationships~1lookup/post" +
                    "/responses/200/content/application~1json/schema",
            ),
        )

    private val problemSchema: Schema =
        registry.getSchema(SchemaLocation.of("$DOCUMENT_URI#/components/schemas/Problem"))

    fun requestErrors(payload: String): List<String> = validate(requestSchema, payload)

    fun responseErrors(payload: String): List<String> = validate(responseSchema, payload)

    fun problemErrors(payload: String): List<String> = validate(problemSchema, payload)

    private fun validate(
        schema: Schema,
        payload: String,
    ): List<String> = schema.validate(json.readTree(payload)).map { it.toString() }

    fun exampleRequest(): String =
        json.writeValueAsString(
            operation.at("/requestBody/content/application~1json/examples/basic/value"),
        )

    fun exampleResponse(): String =
        json.writeValueAsString(
            operation.at("/responses/200/content/application~1json/examples/basic/value"),
        )

    private companion object {
        const val DOCUMENT_URI = "https://team-jegl.local/contracts/social-service.openapi.yaml"
    }
}
