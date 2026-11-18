package com.coupon.domain.event

import jakarta.persistence.LockModeType
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Query

interface CouponEventRepository : JpaRepository<CouponEvent, Long> {

    /** SELECT ... FOR UPDATE. 같은 이벤트의 발급 처리를 직렬화한다. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from CouponEvent e where e.id = :id")
    fun findByIdForUpdate(id: Long): CouponEvent?
}
