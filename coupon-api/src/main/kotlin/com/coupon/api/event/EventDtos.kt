package com.coupon.api.event

import com.coupon.domain.coupon.Coupon
import com.coupon.domain.event.CouponEvent
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Positive
import java.time.Instant

data class CreateEventRequest(
    @field:NotBlank val name: String,
    @field:Positive val totalQuantity: Int,
    val openAt: Instant,
)

/** 이벤트의 불변 정보. 발급 경로에서 매 요청 DB를 조회하지 않도록 캐시한다. */
data class EventInfo(val id: Long, val name: String, val totalQuantity: Int, val openAt: Instant) {
    companion object {
        fun from(e: CouponEvent) = EventInfo(e.id, e.name, e.totalQuantity, e.openAt)
    }
}

data class MyCouponResponse(val eventId: Long, val userId: String, val issuedAt: Instant) {
    companion object {
        fun from(c: Coupon) = MyCouponResponse(c.eventId, c.userId, c.issuedAt)
    }
}

class EventNotFoundException(id: Long) : RuntimeException("event $id not found")
