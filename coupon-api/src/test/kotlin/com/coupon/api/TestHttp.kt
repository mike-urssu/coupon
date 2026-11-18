package com.coupon.api

import org.springframework.http.MediaType
import org.springframework.web.client.RestClient

/** 상태 코드로 예외를 던지지 않는 테스트용 HTTP 헬퍼. */
class TestHttp(port: Int) {
    private val client = RestClient.create("http://localhost:$port")

    data class Res(val status: Int, val body: String)

    fun post(path: String, json: String? = null, userId: String? = null): Res =
        client.post().uri(path).apply {
            userId?.let { header("X-User-Id", it) }
            if (json != null) contentType(MediaType.APPLICATION_JSON).body(json)
        }.exchange { _, res -> Res(res.statusCode.value(), res.bodyTo(String::class.java) ?: "") }

    fun get(path: String, userId: String? = null): Res =
        client.get().uri(path).apply { userId?.let { header("X-User-Id", it) } }
            .exchange { _, res -> Res(res.statusCode.value(), res.bodyTo(String::class.java) ?: "") }
}
