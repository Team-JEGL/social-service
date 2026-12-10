package com.github.teamjegl.social.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import java.util.UUID

@Component
class KnownUsers(
    private val jdbc: JdbcClient,
) {
    fun exists(id: UUID): Boolean =
        jdbc
            .sql("SELECT EXISTS (SELECT 1 FROM known_users WHERE user_id = :id)")
            .param("id", id)
            .query(Boolean::class.javaObjectType)
            .single()

    internal fun record(id: UUID) {
        jdbc
            .sql("INSERT INTO known_users (user_id) VALUES (:id) ON CONFLICT (user_id) DO NOTHING")
            .param("id", id)
            .update()
    }
}
