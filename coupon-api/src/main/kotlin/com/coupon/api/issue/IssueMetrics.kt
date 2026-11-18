package com.coupon.api.issue

import io.micrometer.core.instrument.MeterRegistry
import org.springframework.stereotype.Component

/** Prometheus: coupon_issue_total{mode="redis|db", result="..."} */
@Component
class IssueMetrics(private val meters: MeterRegistry) {
    fun record(mode: String, result: IssueResult) =
        meters.counter("coupon.issue", "mode", mode, "result", result.name).increment()
}
