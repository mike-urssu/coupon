package com.coupon.domain.coupon

import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant

/** 발급된 쿠폰 한 장. (eventId, userId)는 DB unique 제약으로 1인 1매를 보장한다. */
@Entity
@Table(name = "coupon")
class Coupon(
    val eventId: Long,
    val userId: String,
    val issuedAt: Instant,
) {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0
}
