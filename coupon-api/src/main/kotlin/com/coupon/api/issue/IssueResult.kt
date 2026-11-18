package com.coupon.api.issue

import org.springframework.http.HttpStatus

enum class IssueResult(val status: HttpStatus) {
    ISSUED(HttpStatus.OK),
    DUPLICATE(HttpStatus.CONFLICT),
    SOLD_OUT(HttpStatus.CONFLICT),
    NOT_OPEN(HttpStatus.BAD_REQUEST),
    ERROR(HttpStatus.SERVICE_UNAVAILABLE),
}
