package com.coupon.consumer

import com.coupon.domain.message.CouponIssuedMessage
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import tools.jackson.databind.json.JsonMapper

/** Kafka 수신과 역직렬화만 담당한다. 처리 실패는 재시도 후 DLT로 간다 (config/KafkaConfig). */
@Component
class IssuedCouponListener(
    private val service: IssuedCouponService,
    private val json: JsonMapper,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @KafkaListener(topics = [CouponIssuedMessage.TOPIC])
    fun onMessage(record: ConsumerRecord<String, String>) {
        log.debug("[consumer] received: key={} partition={} offset={} value={}",
            record.key(), record.partition(), record.offset(), record.value())
        service.save(json.readValue(record.value(), CouponIssuedMessage::class.java))
    }
}
