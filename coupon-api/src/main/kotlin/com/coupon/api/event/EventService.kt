package com.coupon.api.event

import com.coupon.api.issue.redis.StockRedisRepository
import com.coupon.domain.coupon.CouponRepository
import com.coupon.domain.event.CouponEvent
import com.coupon.domain.event.CouponEventRepository
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import org.slf4j.LoggerFactory
import org.springframework.data.repository.findByIdOrNull
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

@Service
class EventService(
    private val eventRepository: CouponEventRepository,
    private val couponRepository: CouponRepository,
    private val stock: StockRedisRepository,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    // 이벤트 정보는 생성 후 불변이라 무효화 없이 캐시한다.
    private val cache = ConcurrentHashMap<Long, EventInfo>()

    @Transactional
    fun create(name: String, totalQuantity: Int, openAt: Instant): EventInfo {
        val event = eventRepository.save(CouponEvent(name, totalQuantity, openAt))
        stock.load(event.id, totalQuantity)
        log.info("event created: eventId={} name={} totalQuantity={} openAt={} (Redis stock loaded)",
            event.id, name, totalQuantity, openAt)
        return EventInfo.from(event).also { cache[it.id] = it }
    }

    fun get(id: Long): EventInfo = cache.computeIfAbsent(id) {
        log.debug("event cache miss, loading from DB: eventId={}", id)
        EventInfo.from(eventRepository.findByIdOrNull(id) ?: throw EventNotFoundException(id))
    }

    /** DB 기준 조회. A 방식은 consumer 저장 전까지 잠시 없을 수 있다(eventual consistency). */
    fun findMyCoupon(eventId: Long, userId: String): MyCouponResponse? {
        get(eventId)
        return couponRepository.findByEventIdAndUserId(eventId, userId)?.let(MyCouponResponse::from)
            .also { log.debug("my-coupon: eventId={} userId={} found={}", eventId, userId, it != null) }
    }
}
