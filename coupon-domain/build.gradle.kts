// api와 consumer가 공유하는 쿠폰 도메인: JPA 엔티티, Repository, Kafka 메시지 계약, Flyway 마이그레이션 SQL.
import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    `java-library`
    kotlin("jvm")
    kotlin("plugin.jpa")
    kotlin("plugin.allopen")
    id("io.spring.dependency-management")
}

dependencyManagement {
    imports {
        mavenBom(SpringBootPlugin.BOM_COORDINATES)
    }
}

dependencies {
    api("org.springframework.boot:spring-boot-starter-data-jpa")
}

// Hibernate 프록시를 위해 엔티티 클래스를 open으로 만든다.
allOpen {
    annotation("jakarta.persistence.Entity")
    annotation("jakarta.persistence.MappedSuperclass")
    annotation("jakarta.persistence.Embeddable")
}
