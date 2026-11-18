package com.coupon.consumer

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.json.JsonMapper
import java.sql.Timestamp
import java.time.Instant

class OverCapacityException(eventId: Long, userId: String) :
    RuntimeException("event $eventId is full, rejecting coupon for $userId")

@Component
class IssuedCouponListener(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val json: JsonMapper,
) {
    /**
     * 같은 메시지를 재소비해도 unique 제약으로 1건만 남는다.
     * DB가 total_quantity 상한을 최종 보장한다. Redis 보상 후 늦게 전달된 메시지나 Redis 스냅샷 복원으로
     * 판정이 어긋나도 초과 발급되지 않는다. 상한 초과는 예외로 재시도 후 DLT(알람 대상)로 간다.
     * ponytail: 이벤트당 coupon_event 한 행에 쓰기가 몰린다. consumer lag이 커지면 배치 증가로 바꾼다.
     */
    @KafkaListener(topics = ["coupon.issued"])
    fun onMessage(value: String) {
        val msg = json.readTree(value)
        val eventId = msg["eventId"].asLong()
        val userId = msg["userId"].asString()
        val issuedAt = Timestamp.from(Instant.parse(msg["issuedAt"].asString()))

        tx.executeWithoutResult {
            val inserted = jdbc.sql(
                """
                INSERT INTO coupon(event_id, user_id, issued_at) VALUES (?, ?, ?)
                ON CONFLICT (event_id, user_id) DO NOTHING
                """
            ).params(eventId, userId, issuedAt).update()
            if (inserted == 0) return@executeWithoutResult

            val counted = jdbc.sql(
                """
                UPDATE coupon_event SET issued_quantity = issued_quantity + 1
                 WHERE id = ? AND issued_quantity < total_quantity
                """
            ).params(eventId).update()
            if (counted == 0) throw OverCapacityException(eventId, userId)
        }
    }
}
