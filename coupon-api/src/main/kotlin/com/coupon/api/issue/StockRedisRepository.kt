package com.coupon.api.issue

import com.coupon.api.event.RedisKeys
import org.springframework.core.io.ClassPathResource
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.script.RedisScript
import org.springframework.stereotype.Repository

class StockNotLoadedException(eventId: Long) : RuntimeException("stock for event $eventId not loaded in Redis")

@Repository
class StockRedisRepository(private val redis: StringRedisTemplate) {
    private val issueScript = RedisScript.of(ClassPathResource("redis/issue.lua"), Long::class.java)
    private val rollbackScript = RedisScript.of(ClassPathResource("redis/rollback.lua"), Long::class.java)

    fun tryIssue(eventId: Long, userId: String): IssueResult =
        when (val r = redis.execute(issueScript, keys(eventId), userId)) {
            1L -> IssueResult.ISSUED
            2L -> IssueResult.DUPLICATE
            3L -> IssueResult.SOLD_OUT
            -1L -> throw StockNotLoadedException(eventId)
            else -> error("unexpected issue.lua result: $r")
        }

    fun rollback(eventId: Long, userId: String) {
        redis.execute(rollbackScript, keys(eventId), userId)
    }

    private fun keys(eventId: Long) = listOf(RedisKeys.stock(eventId), RedisKeys.issued(eventId))
}
