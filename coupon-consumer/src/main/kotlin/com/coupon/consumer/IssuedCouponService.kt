package com.coupon.consumer

import com.coupon.domain.coupon.Coupon
import com.coupon.domain.coupon.CouponRepository
import com.coupon.domain.event.CouponEventRepository
import com.coupon.domain.message.CouponIssuedMessage
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class UnknownEventException(eventId: Long) : RuntimeException("event $eventId does not exist")

class OverCapacityException(eventId: Long, userId: String) :
    RuntimeException("event $eventId is full, rejecting coupon for $userId")

@Service
class IssuedCouponService(
    private val eventRepository: CouponEventRepository,
    private val couponRepository: CouponRepository,
) {
    /**
     * 발급 메시지를 쿠폰으로 저장한다. 이벤트 행 락으로 같은 이벤트 처리를 직렬화한다.
     * - 같은 메시지 재소비: 이미 있으면 무시 (멱등)
     * - 상한 초과: 예외 → 재시도 후 DLT. Redis 보상 후 늦게 전달된 메시지나 Redis 스냅샷 복원으로
     *   판정이 어긋나도 DB가 초과 발급을 막는다.
     * ponytail: 이벤트당 coupon_event 한 행에 락이 몰린다. consumer lag이 커지면 배치 처리로 바꾼다.
     */
    @Transactional
    fun save(message: CouponIssuedMessage) {
        val event = eventRepository.findByIdForUpdate(message.eventId) ?: throw UnknownEventException(message.eventId)
        if (couponRepository.existsByEventIdAndUserId(message.eventId, message.userId)) return
        if (!event.hasStock()) throw OverCapacityException(message.eventId, message.userId)

        event.issue()
        couponRepository.save(Coupon(message.eventId, message.userId, message.issuedAt))
    }
}
