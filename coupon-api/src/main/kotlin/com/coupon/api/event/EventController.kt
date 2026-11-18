package com.coupon.api.event

import jakarta.validation.Valid
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Positive
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RestControllerAdvice
import java.time.Instant

@RestController
@RequestMapping("/events")
class EventController(
    private val eventService: EventService,
    private val jdbc: JdbcClient,
) {

    data class CreateEventRequest(
        @field:NotBlank val name: String,
        @field:Positive val totalQuantity: Int,
        val openAt: Instant,
    )

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@Valid @RequestBody req: CreateEventRequest): CouponEvent =
        eventService.create(req.name, req.totalQuantity, req.openAt)

    data class MyCoupon(val eventId: Long, val userId: String, val issuedAt: Instant)

    /** DB 기준 조회. A 방식은 consumer 저장 전까지 잠시 404일 수 있다(eventual consistency). */
    @GetMapping("/{id}/my-coupon")
    fun myCoupon(@PathVariable id: Long, @RequestHeader("X-User-Id") @NotBlank userId: String): ResponseEntity<MyCoupon> {
        eventService.get(id)
        return jdbc.sql("SELECT event_id, user_id, issued_at FROM coupon WHERE event_id = ? AND user_id = ?")
            .params(id, userId)
            .query { rs, _ -> MyCoupon(rs.getLong("event_id"), rs.getString("user_id"), rs.getTimestamp("issued_at").toInstant()) }
            .optional()
            .map { ResponseEntity.ok(it) }
            .orElse(ResponseEntity.notFound().build())
    }
}

@RestControllerAdvice
class ApiExceptionHandler {
    @ExceptionHandler(EventNotFoundException::class)
    fun notFound() = ResponseEntity.status(HttpStatus.NOT_FOUND).body(mapOf("result" to "EVENT_NOT_FOUND"))
}
