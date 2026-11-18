package com.coupon.consumer

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import tools.jackson.databind.json.JsonMapper
import java.sql.Timestamp
import java.time.Instant

@Component
class IssuedCouponListener(
    private val jdbc: JdbcClient,
    private val json: JsonMapper,
) {
    /** 같은 메시지를 재소비해도 unique 제약으로 1건만 남는다. */
    @KafkaListener(topics = ["coupon.issued"])
    fun onMessage(value: String) {
        val msg = json.readTree(value)
        jdbc.sql(
            """
            INSERT INTO coupon(event_id, user_id, issued_at) VALUES (?, ?, ?)
            ON CONFLICT (event_id, user_id) DO NOTHING
            """
        ).params(
            msg["eventId"].asLong(),
            msg["userId"].asString(),
            Timestamp.from(Instant.parse(msg["issuedAt"].asString())),
        ).update()
    }
}
