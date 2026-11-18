package com.coupon.api.issue

import jakarta.validation.constraints.NotBlank
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/events/{id}")
class IssueController(private val redisIssue: RedisIssueService) {

    @PostMapping("/issue")
    fun issue(@PathVariable id: Long, @RequestHeader("X-User-Id") @NotBlank userId: String) =
        respond(redisIssue.issue(id, userId))

    private fun respond(result: IssueResult) =
        ResponseEntity.status(result.status).body(mapOf("result" to result.name))
}
