package com.coupon.api.event

import jakarta.validation.Valid
import jakarta.validation.constraints.NotBlank
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/events")
class EventController(private val eventService: EventService) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@Valid @RequestBody req: CreateEventRequest): EventInfo =
        eventService.create(req.name, req.totalQuantity, req.openAt)

    @GetMapping("/{id}/my-coupon")
    fun myCoupon(
        @PathVariable id: Long,
        @RequestHeader("X-User-Id") @NotBlank userId: String,
    ): ResponseEntity<MyCouponResponse> =
        eventService.findMyCoupon(id, userId)?.let { ResponseEntity.ok(it) } ?: ResponseEntity.notFound().build()
}
