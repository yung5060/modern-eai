plugins {
	kotlin("jvm") version "2.4.21"
	kotlin("plugin.spring") version "2.4.21"
	id("org.springframework.boot") version "4.2.0"
	id("io.spring.dependency-management") version "1.1.7"
}

group = "com.eai"
version = "0.0.1-SNAPSHOT"
description = "Modern EAI Gateway Application"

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
	// Production-ready operational endpoints (health checks, metrics, app info)
	implementation("org.springframework.boot:spring-boot-starter-actuator")
	// Jakarta Bean Validation support (@Valid, @NotBlank, etc.) for payloads and config
	implementation("org.springframework.boot:spring-boot-starter-validation")
	// Reactive non-blocking web stack built on Project Reactor and Netty (WebFlux + WebClient)
	implementation("org.springframework.boot:spring-boot-starter-webflux")
	// Reactive Spring Cloud Gateway server for route-scoped GatewayFilters and Netty proxying
	implementation("org.springframework.cloud:spring-cloud-starter-gateway-server-webflux")
	// Spring Cloud Config client for loading and refreshing externalized properties from Config Server
	implementation("org.springframework.cloud:spring-cloud-starter-config")
	// Spring for Apache Kafka for publishing gateway request/response JSON logs
	implementation("org.springframework.boot:spring-boot-starter-kafka")
	// Pure-Java Brotli decoder for decoding Content-Encoding: br HTTP bodies in Kafka logs
	implementation("org.brotli:dec:0.1.2")
	// Zstandard decoder (matching kafka-clients runtime version) for Content-Encoding: zstd HTTP bodies
	implementation("com.github.luben:zstd-jni:1.5.7-17")
	// Propagates ThreadLocal context (MDC logs, tracing) automatically across Reactor and Coroutines
	implementation("io.micrometer:context-propagation")
	// Idiomatic Kotlin extension functions for Reactor types (e.g., .toMono(), .toFlux())
	implementation("io.projectreactor.kotlin:reactor-kotlin-extensions")
	// Kotlin runtime reflection required by Spring DI, WebFlux routing, and Jackson
	implementation("org.jetbrains.kotlin:kotlin-reflect")
	// Bridges Kotlin Coroutines (suspend functions, Flow) with Reactor (Mono, Flux)
	implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor")
	// Provides MDCContext to preserve SLF4J logging context across coroutine suspensions
	implementation("org.jetbrains.kotlinx:kotlinx-coroutines-slf4j")
	// Jackson 3 Kotlin module for serializing/deserializing Kotlin data classes and default values
	implementation("tools.jackson.module:jackson-module-kotlin")

	// Spring Boot 4 modular test support for Actuator endpoints
	testImplementation("org.springframework.boot:spring-boot-starter-actuator-test")
	// Spring Boot 4 modular test support for Bean Validation
	testImplementation("org.springframework.boot:spring-boot-starter-validation-test")
	// Spring Boot 4 modular test support for WebFlux (@WebFluxTest, WebTestClient)
	testImplementation("org.springframework.boot:spring-boot-starter-webflux-test")
	// Spring Boot 4 modular test support for Kafka (@EmbeddedKafka, KafkaTestUtils)
	testImplementation("org.springframework.boot:spring-boot-starter-kafka-test")
	// Reactor testing utilities (StepVerifier) for asserting Mono/Flux streams
	testImplementation("io.projectreactor:reactor-test")
	// Kotlin test assertions (assertEquals, etc.) integrated with JUnit 5
	testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
	// Coroutine testing utilities (runTest, virtual time) for testing suspend functions and Flow
	testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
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
