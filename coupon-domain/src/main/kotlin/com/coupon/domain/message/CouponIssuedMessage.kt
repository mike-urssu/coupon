package com.coupon.domain.message

import java.time.Instant

/** coupon-api → coupon-consumer Kafka 메시지 계약. key는 userId, value는 이 클래스의 JSON. */
data class CouponIssuedMessage(
    val eventId: Long,
    val userId: String,
    val issuedAt: Instant,
) {
    companion object {
        const val TOPIC = "coupon.issued"
        const val PARTITIONS = 6
    }
}
