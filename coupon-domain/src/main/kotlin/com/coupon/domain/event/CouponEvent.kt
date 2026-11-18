package com.coupon.domain.event

import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant

/** 선착순 쿠폰 이벤트. 수량과 오픈 시각은 생성 후 바뀌지 않고, 발급 수만 증가한다. */
@Entity
@Table(name = "coupon_event")
class CouponEvent(
    val name: String,
    val totalQuantity: Int,
    val openAt: Instant,
) {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0

    /** DB 기준 발급 수. C baseline 판정과 consumer 상한 보장에 쓴다. */
    var issuedQuantity: Int = 0
        protected set

    val createdAt: Instant = Instant.now()

    fun isOpen(now: Instant): Boolean = !now.isBefore(openAt)

    fun hasStock(): Boolean = issuedQuantity < totalQuantity

    fun issue() {
        check(hasStock()) { "event $id is sold out" }
        issuedQuantity++
    }
}
