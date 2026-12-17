plugins {
	kotlin("jvm") version "2.4.21"
	kotlin("plugin.spring") version "2.4.21"
	id("org.springframework.boot") version "4.2.0"
	id("io.spring.dependency-management") version "1.1.7"
}

group = "com.eai"
version = "0.0.1-SNAPSHOT"
description = "Modern EAI Spring Cloud Config Server"

java {
	toolchain {
		languageVersion = JavaLanguageVersion.of(21)
	}
}

repositories {
	mavenCentral()
}

extra["springCloudVersion"] = "2026.0.0"

dependencies {
	// Spring Cloud Config Server for serving externalized configuration files
	implementation("org.springframework.cloud:spring-cloud-config-server")
	// Production-ready operational endpoints (health checks, app info)
	implementation("org.springframework.boot:spring-boot-starter-actuator")
	// Kotlin runtime reflection required by Spring DI and Jackson
	implementation("org.jetbrains.kotlin:kotlin-reflect")
	// Jackson 3 Kotlin module for serializing/deserializing Kotlin types
	implementation("tools.jackson.module:jackson-module-kotlin")

	// Spring Boot 4 test support
	testImplementation("org.springframework.boot:spring-boot-starter-test")
	// Kotlin test assertions integrated with JUnit 5
	testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
	// JUnit Platform test engine launcher required by Gradle 9 to execute tests
	testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

dependencyManagement {
	imports {
		mavenBom("org.springframework.cloud:spring-cloud-dependencies:${property("springCloudVersion")}")
	}
}

kotlin {
	compilerOptions {
		freeCompilerArgs.addAll("-Xjsr305=strict", "-Xemit-jvm-type-annotations")
	}
}

tasks.withType<Test> {
	useJUnitPlatform()
}
