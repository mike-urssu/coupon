package com.coupon.api.event

import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

@Service
class EventService(
    private val jdbc: JdbcClient,
    private val redis: StringRedisTemplate,
) {
    // 이벤트는 생성 후 불변이라 무효화 없이 캐시한다.
    private val cache = ConcurrentHashMap<Long, CouponEvent>()

    fun create(name: String, totalQuantity: Int, openAt: Instant): CouponEvent {
        val id = jdbc.sql(
            "INSERT INTO coupon_event(name, total_quantity, open_at) VALUES (?, ?, ?) RETURNING id"
        ).params(name, totalQuantity, Timestamp.from(openAt)).query(Long::class.java).single()
        redis.opsForValue().set(RedisKeys.stock(id), totalQuantity.toString())
        return CouponEvent(id, name, totalQuantity, openAt).also { cache[id] = it }
    }

    fun get(id: Long): CouponEvent = cache[id] ?: load(id).also { cache[id] = it }

    private fun load(id: Long): CouponEvent =
        jdbc.sql("SELECT id, name, total_quantity, open_at FROM coupon_event WHERE id = ?")
            .param(id)
            .query { rs, _ ->
                CouponEvent(rs.getLong("id"), rs.getString("name"), rs.getInt("total_quantity"),
                    rs.getTimestamp("open_at").toInstant())
            }
            .optional()
            .orElseThrow { EventNotFoundException(id) }
}
