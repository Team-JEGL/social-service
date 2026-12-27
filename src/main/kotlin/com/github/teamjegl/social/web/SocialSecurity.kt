package com.github.teamjegl.social.web

import com.github.teamjegl.social.relationship.isUuid7
import com.nimbusds.jwt.SignedJWT
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.security.authorization.AuthorizationDecision
import org.springframework.security.authorization.AuthorizationManager
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.access.intercept.RequestAuthorizationContext
import java.time.Instant

@ConfigurationProperties("social.security")
data class SocialSecurityProperties(
    val issuer: String,
    val jwkSetUri: String = "",
)

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(SocialSecurityProperties::class)
class SocialSecurity(
    private val settings: SocialSecurityProperties,
) {
    @Bean
    fun jwtDecoder(): NimbusJwtDecoder {
        val builder =
            if (settings.jwkSetUri.isBlank()) {
                NimbusJwtDecoder.withIssuerLocation(settings.issuer)
            } else {
                NimbusJwtDecoder.withJwkSetUri(settings.jwkSetUri)
            }
        val decoder = builder.jwsAlgorithm(SignatureAlgorithm.RS256).build()
        val tokenType = JwtTypeValidator("at+jwt", "application/at+jwt", "JWT").apply { setAllowEmpty(true) }
        val standard = JwtValidators.createDefaultWithValidators(JwtIssuerValidator(settings.issuer), tokenType)
        decoder.setJwtValidator { jwt ->
            val result = standard.validate(jwt)
            if (result.hasErrors()) result else validateClaims(jwt)
        }
        return decoder
    }

    @Bean
    fun security(
        http: HttpSecurity,
        problems: Problems,
    ): SecurityFilterChain {
        http
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it.requestMatchers("/actuator/health", "/actuator/health/**").permitAll()
                it
                    .requestMatchers(HttpMethod.GET, "/api/v1/me/**")
                    .access(access("social.relationship:read", ::userToken))
                it
                    .requestMatchers("/api/v1/me/**")
                    .access(access("social.relationship:write", ::userToken))
                it
                    .requestMatchers(HttpMethod.POST, "/api/v1/internal/relationships/lookup")
                    .access(access(INTERNAL_LOOKUP_SCOPE, ::internalLookupToken))
                it.anyRequest().denyAll()
            }.oauth2ResourceServer {
                it.jwt { }
                it.authenticationEntryPoint { request, response, _ ->
                    val auth = request.getHeader("Authorization")
                    val challenge =
                        if (auth == null ||
                            !auth.startsWith(BEARER_PREFIX, ignoreCase = true) ||
                            auth.substring(BEARER_PREFIX.length).isBlank()
                        ) {
                            "Bearer"
                        } else {
                            "Bearer error=\"invalid_token\""
                        }
                    response.setHeader("WWW-Authenticate", challenge)
                    problems.write(request, response, 401, "AUTH_UNAUTHENTICATED")
                }
                it.accessDeniedHandler { request, response, _ ->
                    val scope = request.getAttribute("social.requiredScope") as? String
                    val code =
                        if (scope == null) {
                            "AUTH_FORBIDDEN"
                        } else {
                            response.setHeader(
                                "WWW-Authenticate",
                                "Bearer error=\"insufficient_scope\", scope=\"$scope\"",
                            )
                            "AUTH_INSUFFICIENT_SCOPE"
                        }
                    problems.write(request, response, 403, code)
                }
            }
        return http.build()
    }

    private fun access(
        scope: String,
        allowed: (Jwt) -> Boolean,
    ): AuthorizationManager<RequestAuthorizationContext> =
        AuthorizationManager { authentication, context ->
            val token = authentication.get() as? JwtAuthenticationToken
            val hasScope = token?.authorities?.any { it.authority == "SCOPE_$scope" } == true
            if (token != null && !hasScope) context.request.setAttribute("social.requiredScope", scope)
            AuthorizationDecision(token != null && hasScope && allowed(token.token))
        }

    private fun userToken(jwt: Jwt): Boolean =
        isUuid7(jwt.subject) && jwt.subject != jwt.getClaimAsString("client_id") &&
            userClaims.all(jwt.claims::containsKey)

    internal fun internalLookupToken(jwt: Jwt): Boolean {
        val clientId = jwt.getClaimAsString("client_id")
        return clientId != null &&
            jwt.subject == clientId &&
            forbiddenServiceClaims.none(jwt.claims::containsKey) &&
            clientId in allowedInternalLookupClients
    }

    private fun validateClaims(jwt: Jwt): OAuth2TokenValidatorResult {
        val raw = SignedJWT.parse(jwt.tokenValue).payload.toJSONObject()
        val valid =
            jwt.headers["kid"] is String && (jwt.headers["kid"] as String).isNotBlank() &&
                jwt.audience.orEmpty().contains("social-service") &&
                validLifetime(jwt) &&
                raw.nonemptyString("sub", 255) && raw.nonemptyString("client_id", 255) &&
                raw.nonemptyString("jti", 255) && raw["scope"] is String
        return if (valid) {
            OAuth2TokenValidatorResult.success()
        } else {
            OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token"))
        }
    }

    private fun validLifetime(jwt: Jwt): Boolean {
        val issued = jwt.issuedAt
        val expires = jwt.expiresAt
        return issued != null && expires != null &&
            issued <= Instant.now().plusSeconds(60) && expires > issued && expires <= issued.plusSeconds(900)
    }

    private fun Map<String, Any?>.nonemptyString(
        name: String,
        max: Int,
    ) = (get(name) as? String)?.let { it.isNotBlank() && it.length <= max } == true

    private companion object {
        const val BEARER_PREFIX = "Bearer "
        const val INTERNAL_LOOKUP_SCOPE = "social.relationship.internal:read"
        val userClaims = setOf("roles", "auth_time", "amr", "sid")
        val forbiddenServiceClaims = userClaims + "acr"
        val allowedInternalLookupClients = setOf("svc-content", "svc-activity", "svc-user", "svc-community")
    }
}
