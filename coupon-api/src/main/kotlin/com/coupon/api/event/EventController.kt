package com.coupon.api.event

import jakarta.validation.Valid
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Positive
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RestControllerAdvice
import java.time.Instant

@RestController
@RequestMapping("/events")
class EventController(private val eventService: EventService) {

    data class CreateEventRequest(
        @field:NotBlank val name: String,
        @field:Positive val totalQuantity: Int,
        val openAt: Instant,
    )

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@Valid @RequestBody req: CreateEventRequest): CouponEvent =
        eventService.create(req.name, req.totalQuantity, req.openAt)
}

@RestControllerAdvice
class ApiExceptionHandler {
    @ExceptionHandler(EventNotFoundException::class)
    fun notFound() = ResponseEntity.status(HttpStatus.NOT_FOUND).body(mapOf("result" to "EVENT_NOT_FOUND"))
}
