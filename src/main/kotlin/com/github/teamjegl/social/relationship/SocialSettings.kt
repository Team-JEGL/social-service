package com.github.teamjegl.social.relationship

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.util.UUID

enum class FollowApproval { PUBLIC, PRIVATE }

data class SocialSettings(
    val followApproval: FollowApproval,
)

@Repository
class SocialSettingsStore(
    private val jdbc: JdbcClient,
) {
    fun get(userId: UUID): SocialSettings {
        val approval =
            jdbc
                .sql("SELECT follow_approval FROM social_settings WHERE user_id = :userId")
                .param("userId", userId)
                .query(String::class.java)
                .optional()
                .orElse(FollowApproval.PUBLIC.name)
        return SocialSettings(FollowApproval.valueOf(approval))
    }

    fun update(
        userId: UUID,
        approval: FollowApproval,
    ): SocialSettings {
        jdbc
            .sql(
                """
                INSERT INTO social_settings (user_id, follow_approval) VALUES (:userId, :approval)
                ON CONFLICT (user_id) DO UPDATE SET follow_approval = EXCLUDED.follow_approval
                """.trimIndent(),
            ).param("userId", userId)
            .param("approval", approval.name)
            .update()
        return SocialSettings(approval)
    }
}
