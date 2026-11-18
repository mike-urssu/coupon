package com.coupon.consumer

import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.testcontainers.kafka.KafkaContainer
import kotlin.test.assertEquals

/** consumer가 api보다 먼저 떠도 토픽이 auto-create(파티션 1)로 만들어지면 안 된다. */
@Import(TestcontainersConfiguration::class)
@SpringBootTest(properties = ["spring.flyway.enabled=true"])
class TopicTest(@Autowired val container: KafkaContainer) {

    @Test
    fun `consumer 기동 시 coupon_issued가 파티션 6개로 생성된다`() {
        AdminClient.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to container.bootstrapServers)).use {
            val desc = it.describeTopics(listOf("coupon.issued", "coupon.issued.DLT")).allTopicNames().get()
            assertEquals(6, desc["coupon.issued"]!!.partitions().size)
            assertEquals(1, desc["coupon.issued.DLT"]!!.partitions().size)
        }
    }
}
