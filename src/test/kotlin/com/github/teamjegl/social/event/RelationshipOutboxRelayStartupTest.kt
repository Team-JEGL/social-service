package com.github.teamjegl.social.event

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.Mockito
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Configuration
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate

class RelationshipOutboxRelayStartupTest {
    private val contextRunner =
        ApplicationContextRunner()
            .withInitializer(ConfigDataApplicationContextInitializer())
            .withUserConfiguration(RelationshipOutboxRelay::class.java, ProducerConfiguration::class.java)
            .withBean(JdbcClient::class.java, { Mockito.mock(JdbcClient::class.java) })
            .withBean(KafkaTemplate::class.java, { Mockito.mock(KafkaTemplate::class.java) })

    @Test
    fun `starts with application defaults`() {
        contextRunner.run { assertThat(it).hasSingleBean(RelationshipOutboxRelay::class.java) }
    }

    @ParameterizedTest
    @CsvSource("39999,5000", "119999,0", "10000,6874")
    fun `starts below the lease`(
        delivery: String,
        block: String,
    ) {
        configured(delivery, block).run { assertThat(it).hasSingleBean(RelationshipOutboxRelay::class.java) }
    }

    @ParameterizedTest
    @CsvSource(
        "40000,5000",
        "40001,5000",
        "10000,6875",
        "120000,0",
        "10000,9223372036854775807",
        "10000,-1",
        "-1,5000",
    )
    fun `rejects invalid producer timeouts at startup`(
        delivery: String,
        block: String,
    ) {
        configured(delivery, block).run {
            assertThat(it).hasFailed()
            assertThat(it.startupFailure).hasRootCauseInstanceOf(IllegalArgumentException::class.java)
        }
    }

    private fun configured(
        delivery: String,
        block: String,
    ): ApplicationContextRunner =
        contextRunner.withPropertyValues(
            "spring.kafka.producer.properties[delivery.timeout.ms]=$delivery",
            "spring.kafka.producer.properties[max.block.ms]=$block",
        )

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(KafkaProperties::class)
    class ProducerConfiguration
}
