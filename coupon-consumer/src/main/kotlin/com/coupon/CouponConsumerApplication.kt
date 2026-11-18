package com.coupon

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

// com.coupon 패키지에 두어 coupon-domain(com.coupon.domain)의 엔티티와 Repository도 스캔한다.
@SpringBootApplication
class CouponConsumerApplication

fun main(args: Array<String>) {
    runApplication<CouponConsumerApplication>(*args)
}
