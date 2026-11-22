package com.coupon.api.messaging

import com.coupon.domain.message.CouponIssuedMessage
import java.util.concurrent.TimeUnit
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import tools.jackson.databind.json.JsonMapper

@Component
class IssuedEventPublisher(
    private val kafka: KafkaTemplate<String, String>,
    private val json: JsonMapper,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /**
     * 동기 발행. ack가 없거나 실패하면 예외를 던진다.
     * 실제 상한은 producer의 max.block.ms + delivery.timeout.ms(application.yml)이고, get 타임아웃은 안전장치다.
     */
    fun publish(message: CouponIssuedMessage) {
        val sent = kafka.send(CouponIssuedMessage.TOPIC, message.userId, json.writeValueAsString(message))
            .get(5, TimeUnit.SECONDS)
        val meta = sent.recordMetadata
        log.debug("[kafka] published: eventId={} userId={} partition={} offset={}",
            message.eventId, message.userId, meta.partition(), meta.offset())
    }
}
