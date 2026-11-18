package com.coupon.consumer.config

import com.coupon.domain.message.CouponIssuedMessage
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.TopicPartition
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.CommonErrorHandler
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.FixedBackOff

@Configuration(proxyBeanMethods = false)
class KafkaConfig {

    /**
     * 1초 간격 3회 재시도 후 `<topic>.DLT`(coupon.issued.DLT)로 보낸다. Boot가 기본 listener factory에 적용한다.
     * Spring Kafka 4 기본 접미사는 `-dlt`라서 이름을 명시한다. 파티션 -1이면 producer가 파티션을 고른다.
     */
    @Bean
    fun errorHandler(kafka: KafkaTemplate<Any, Any>): CommonErrorHandler {
        val recoverer = DeadLetterPublishingRecoverer(kafka) { record, _ -> TopicPartition("${record.topic()}.DLT", -1) }
        return DefaultErrorHandler(recoverer, FixedBackOff(1000L, 3L))
    }

    /**
     * 기동 순서와 무관하게 토픽을 보장한다. consumer가 먼저 구독하면 브로커 auto-create로 파티션 1개짜리가 생기기 때문.
     * ponytail: 로컬 단일 브로커 기준 복제 1. M3에서 Strimzi KafkaTopic이 단일 출처가 되면 제거한다.
     */
    @Bean
    fun issuedTopic(): NewTopic =
        TopicBuilder.name(CouponIssuedMessage.TOPIC).partitions(CouponIssuedMessage.PARTITIONS).replicas(1).build()

    @Bean
    fun issuedDltTopic(): NewTopic = TopicBuilder.name("${CouponIssuedMessage.TOPIC}.DLT").partitions(1).replicas(1).build()
}
