package com.coupon.consumer

import com.coupon.domain.message.CouponIssuedMessage
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import tools.jackson.databind.json.JsonMapper

/** Kafka 수신과 역직렬화만 담당한다. 처리 실패는 재시도 후 DLT로 간다 (config/KafkaConfig). */
@Component
class IssuedCouponListener(
    private val service: IssuedCouponService,
    private val json: JsonMapper,
) {
    @KafkaListener(topics = [CouponIssuedMessage.TOPIC])
    fun onMessage(value: String) {
        service.save(json.readValue(value, CouponIssuedMessage::class.java))
    }
}
