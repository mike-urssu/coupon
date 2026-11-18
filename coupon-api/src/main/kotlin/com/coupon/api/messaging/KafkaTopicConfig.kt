package com.coupon.api.messaging

import com.coupon.domain.message.CouponIssuedMessage
import org.apache.kafka.clients.admin.NewTopic
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder

@Configuration(proxyBeanMethods = false)
class KafkaTopicConfig {
    // ponytail: 로컬 단일 브로커 기준 복제 1. k8s에서는 Strimzi KafkaTopic(복제 3)으로 관리한다 (M3).
    @Bean
    fun issuedTopic(): NewTopic =
        TopicBuilder.name(CouponIssuedMessage.TOPIC).partitions(CouponIssuedMessage.PARTITIONS).replicas(1).build()
}
