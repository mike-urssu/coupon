package com.coupon.api.issue.redis

import com.coupon.api.TestcontainersConfiguration
import com.coupon.api.issue.IssueResult
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.data.redis.core.StringRedisTemplate

@Import(TestcontainersConfiguration::class)
@SpringBootTest
class StockRedisRepositoryTest(
    @Autowired val repo: StockRedisRepository,
    @Autowired val redis: StringRedisTemplate,
) {
    companion object {
        private val seq = AtomicLong(1_000_000)
    }

    private fun eventWithStock(stock: Int): Long =
        seq.incrementAndGet().also { redis.opsForValue().set(RedisKeys.stock(it), stock.toString()) }

    private fun concurrently(userIds: List<String>, eventId: Long): Map<IssueResult, Int> {
        val pool = Executors.newFixedThreadPool(64)
        try {
            return pool.invokeAll(userIds.map { u -> Callable { repo.tryIssue(eventId, u) } })
                .map { it.get() }.groupingBy { it }.eachCount()
        } finally {
            pool.shutdown()
        }
    }

    @Test
    fun `재고 100에 사용자 1000명 동시 요청 시 정확히 100건 발급`() {
        val eventId = eventWithStock(100)

        val counts = concurrently((0 until 1000).map { "u$it" }, eventId)

        assertEquals(100, counts[IssueResult.ISSUED])
        assertEquals(900, counts[IssueResult.SOLD_OUT])
        assertEquals("0", redis.opsForValue().get(RedisKeys.stock(eventId)))
        assertEquals(100L, redis.opsForSet().size(RedisKeys.issued(eventId)))
    }

    @Test
    fun `같은 사용자 10회 동시 요청 시 1건만 발급`() {
        val eventId = eventWithStock(100)

        val counts = concurrently(List(10) { "same" }, eventId)

        assertEquals(1, counts[IssueResult.ISSUED])
        assertEquals(9, counts[IssueResult.DUPLICATE])
    }

    @Test
    fun `stock 키가 없으면 NOT_LOADED`() {
        assertThrows<StockNotLoadedException> { repo.tryIssue(seq.incrementAndGet(), "u1") }
    }

    @Test
    fun `rollback은 재고와 Set을 복구`() {
        val eventId = eventWithStock(1)
        repo.tryIssue(eventId, "u1")

        repo.rollback(eventId, "u1")

        assertEquals("1", redis.opsForValue().get(RedisKeys.stock(eventId)))
        assertFalse(redis.opsForSet().isMember(RedisKeys.issued(eventId), "u1")!!)
    }

    @Test
    fun `rollback은 멱등`() {
        val eventId = eventWithStock(1)
        repo.tryIssue(eventId, "u1")

        repo.rollback(eventId, "u1")
        repo.rollback(eventId, "u1")

        assertEquals("1", redis.opsForValue().get(RedisKeys.stock(eventId)))
    }
}
