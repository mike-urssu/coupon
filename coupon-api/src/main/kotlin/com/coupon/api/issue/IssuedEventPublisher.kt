package com.coupon.api.issue

import org.apache.kafka.clients.admin.NewTopic
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.concurrent.TimeUnit

const val ISSUED_TOPIC = "coupon.issued"

@Component
class IssuedEventPublisher(
    private val kafka: KafkaTemplate<String, String>,
    private val json: JsonMapper,
) {
    /** 동기 발행. 3초 안에 ack가 없거나 실패하면 예외를 던진다. */
    fun publish(eventId: Long, userId: String, issuedAt: Instant) {
        val value = json.writeValueAsString(
            mapOf("eventId" to eventId, "userId" to userId, "issuedAt" to issuedAt.toString())
        )
        kafka.send(ISSUED_TOPIC, userId, value).get(3, TimeUnit.SECONDS)
    }
}

@Configuration(proxyBeanMethods = false)
class IssuedTopicConfig {
    // ponytail: 로컬 단일 브로커 기준 복제 1. k8s에서는 Strimzi KafkaTopic(복제 3)으로 관리한다 (M3).
    @Bean
    fun issuedTopic(): NewTopic = TopicBuilder.name(ISSUED_TOPIC).partitions(6).replicas(1).build()
}
