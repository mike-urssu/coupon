package com.coupon.domain.coupon

import org.springframework.data.jpa.repository.JpaRepository

interface CouponRepository : JpaRepository<Coupon, Long> {
    fun existsByEventIdAndUserId(eventId: Long, userId: String): Boolean
    fun findByEventIdAndUserId(eventId: Long, userId: String): Coupon?
}
