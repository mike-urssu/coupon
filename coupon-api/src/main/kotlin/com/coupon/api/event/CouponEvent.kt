package com.coupon.api.event

import java.time.Instant

data class CouponEvent(val id: Long, val name: String, val totalQuantity: Int, val openAt: Instant)

class EventNotFoundException(id: Long) : RuntimeException("event $id not found")

/** 쿠폰 도메인 Redis 키. `{eventId}` 해시태그로 Redis Cluster에서도 같은 슬롯에 둔다. */
object RedisKeys {
    fun stock(eventId: Long) = "coupon:{$eventId}:stock"
    fun issued(eventId: Long) = "coupon:{$eventId}:issued"
}
