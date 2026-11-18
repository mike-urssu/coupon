package com.coupon.api

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import kotlin.test.assertTrue

@Import(TestcontainersConfiguration::class)
@SpringBootTest
class SchemaTest(@Autowired val jdbc: JdbcClient) {

    @Test
    fun `마이그레이션 후 테이블이 존재한다`() {
        val tables = jdbc.sql("select table_name from information_schema.tables where table_schema = 'public'")
            .query(String::class.java).list()
        assertTrue(tables.containsAll(listOf("coupon_event", "coupon")), "tables=$tables")
    }
}
