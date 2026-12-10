package com.github.teamjegl.social

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication(proxyBeanMethods = false)
@EnableScheduling
class SocialApplication

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    runApplication<SocialApplication>(*args)
}
