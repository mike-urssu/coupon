package com.coupon.api.issue.redis

import com.coupon.api.issue.IssueResult
import org.springframework.core.io.ClassPathResource
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.script.RedisScript
import org.springframework.stereotype.Repository

/** 쿠폰 도메인 Redis 키. `{eventId}` 해시태그로 Redis Cluster에서도 같은 슬롯에 둔다. */
object RedisKeys {
    fun stock(eventId: Long) = "coupon:{$eventId}:stock"
    fun issued(eventId: Long) = "coupon:{$eventId}:issued"
}

class StockNotLoadedException(eventId: Long) : RuntimeException("stock for event $eventId not loaded in Redis")

@Repository
class StockRedisRepository(private val redis: StringRedisTemplate) {
    private val issueScript = RedisScript.of(ClassPathResource("redis/issue.lua"), Long::class.java)
    private val rollbackScript = RedisScript.of(ClassPathResource("redis/rollback.lua"), Long::class.java)

    fun load(eventId: Long, quantity: Int) {
        redis.opsForValue().set(RedisKeys.stock(eventId), quantity.toString())
    }

    /** 중복 확인 → 재고 확인 → 차감 + 발급자 등록을 원자적으로 실행한다. */
    fun tryIssue(eventId: Long, userId: String): IssueResult =
        when (val r = redis.execute(issueScript, keys(eventId), userId)) {
            1L -> IssueResult.ISSUED
            2L -> IssueResult.DUPLICATE
            3L -> IssueResult.SOLD_OUT
            -1L -> throw StockNotLoadedException(eventId)
            else -> error("unexpected issue.lua result: $r")
        }

    /** tryIssue 보상. 같은 사용자로 여러 번 호출해도 재고는 한 번만 늘어난다. */
    fun rollback(eventId: Long, userId: String) {
        redis.execute(rollbackScript, keys(eventId), userId)
    }

    private fun keys(eventId: Long) = listOf(RedisKeys.stock(eventId), RedisKeys.issued(eventId))
}
