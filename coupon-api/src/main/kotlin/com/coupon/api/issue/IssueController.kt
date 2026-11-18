package com.coupon.api.issue

import com.coupon.api.issue.db.DbIssueService
import com.coupon.api.issue.redis.RedisIssueService
import jakarta.validation.constraints.NotBlank
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/events/{id}")
class IssueController(
    private val redisIssue: RedisIssueService,
    private val dbIssue: DbIssueService,
) {
    /** A 방식: Redis 판정 + Kafka 비동기 저장. */
    @PostMapping("/issue")
    fun issue(@PathVariable id: Long, @RequestHeader("X-User-Id") @NotBlank userId: String) =
        respond(redisIssue.issue(id, userId))

    /** C baseline: DB 비관적 락으로 판정. */
    @PostMapping("/issue-db")
    fun issueDb(@PathVariable id: Long, @RequestHeader("X-User-Id") @NotBlank userId: String) =
        respond(dbIssue.issue(id, userId))

    private fun respond(result: IssueResult) =
        ResponseEntity.status(result.status).body(mapOf("result" to result.name))
}
