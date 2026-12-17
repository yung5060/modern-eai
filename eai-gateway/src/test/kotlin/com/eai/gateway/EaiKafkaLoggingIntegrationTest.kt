package com.eai.gateway

import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.http.MediaType
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.test.EmbeddedKafkaBroker
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.kafka.test.utils.KafkaTestUtils
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Mono
import reactor.netty.DisposableServer
import reactor.netty.http.server.HttpServer
import tools.jackson.databind.ObjectMapper
import java.nio.charset.Charset
import java.time.Duration
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "management.server.port=0",
        "spring.cloud.config.enabled=false",
        "eai.gateway.kafka.enabled=true",
        "eai.gateway.kafka.topic=gateway-logs",
        "spring.kafka.bootstrap-servers=\${spring.embedded.kafka.brokers}",
    ],
)
@EmbeddedKafka(partitions = 1, topics = ["gateway-logs"])
class EaiKafkaLoggingIntegrationTest {

    @LocalServerPort
    private var gatewayPort: Int = 0

    @Autowired
    private lateinit var embeddedKafkaBroker: EmbeddedKafkaBroker

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    private lateinit var consumer: Consumer<String, String>

    private fun webTestClient(): WebTestClient = WebTestClient.bindToServer()
        .baseUrl("http://localhost:$gatewayPort")
        .build()

    @BeforeEach
    fun setupConsumer() {
        val props = KafkaTestUtils.consumerProps(
            embeddedKafkaBroker,
            "test-group-${UUID.randomUUID()}",
            true,
        )
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "latest"
        consumer = DefaultKafkaConsumerFactory(
            props,
            StringDeserializer(),
            StringDeserializer(),
        ).createConsumer()
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "gateway-logs")
        // embeddedKafkaBroker.consumeFromAnEmbeddedTopic seeks to beginning by default;
        // seek to the current end offset so each test only reads records produced by itself.
        consumer.seekToEnd(consumer.assignment())
        consumer.assignment().forEach { consumer.position(it) }
    }

    @AfterEach
    fun tearDownConsumer() {
        if (::consumer.isInitialized) {
            consumer.close()
        }
    }

    private fun pollRecords(expectedCount: Int): List<ConsumerRecord<String, String>> {
        val collected = mutableListOf<ConsumerRecord<String, String>>()
        val deadline = System.currentTimeMillis() + 10_000
        while (collected.size < expectedCount && System.currentTimeMillis() < deadline) {
            val batch = consumer.poll(Duration.ofMillis(200))
            batch.forEach { collected.add(it) }
        }
        return collected
    }

    @Test
    fun `publishes correlated req and res JSON logs using UUID extracted from REST header`() {
        val expectedUuid = "550e8400-e29b-41d4-a716-446655440001"
        val requestJson = """{"orderId":"ORD-77","amount":12000}"""
        val expectedResponseJson = """{"status":"CREATED","orderId":"ORD-77"}"""

        webTestClient().post()
            .uri("/REST/orders")
            .header("X-Interface-Id", "IF_REST_LOG")
            .header("X-Uuid", expectedUuid)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(requestJson)
            .exchange()
            .expectStatus().isOk
            .expectBody(String::class.java)
            .isEqualTo(expectedResponseJson)

        val records = pollRecords(2)
        assertEquals(2, records.size, "Expected 2 Kafka records (req and res)")

        val reqNode = objectMapper.readTree(records[0].value())
        val resNode = objectMapper.readTree(records[1].value())

        assertEquals(expectedUuid, reqNode["uuid"].asString())
        assertEquals(expectedUuid, resNode["uuid"].asString())
        assertEquals(expectedUuid, records[0].key())
        assertEquals(expectedUuid, records[1].key())

        assertEquals(setOf("uuid", "type", "body"), reqNode.propertyNames().toSet())
        assertEquals(setOf("uuid", "type", "body"), resNode.propertyNames().toSet())

        assertEquals("req", reqNode["type"].asString())
        assertEquals(requestJson, reqNode["body"].asString())

        assertEquals("res", resNode["type"].asString())
        assertEquals(expectedResponseJson, resNode["body"].asString())
    }

    @Test
    fun `publishes req with empty body and res with payload for REST GET using header UUID`() {
        val expectedUuid = "550e8400-e29b-41d4-a716-446655440002"

        webTestClient().get()
            .uri("/REST/ping")
            .header("X-Interface-Id", "IF_REST_LOG")
            .header("X-Uuid", expectedUuid)
            .exchange()
            .expectStatus().isOk
            .expectBody(String::class.java)
            .isEqualTo("""{"ok":true}""")

        val records = pollRecords(2)
        assertEquals(2, records.size)

        val reqNode = objectMapper.readTree(records[0].value())
        val resNode = objectMapper.readTree(records[1].value())

        assertEquals(expectedUuid, reqNode["uuid"].asString())
        assertEquals(expectedUuid, resNode["uuid"].asString())
        assertEquals("req", reqNode["type"].asString())
        assertEquals("", reqNode["body"].asString())
        assertEquals("res", resNode["type"].asString())
        assertEquals("""{"ok":true}""", resNode["body"].asString())
    }

    @Test
    fun `publishes correlated MS949 req and res logs using UUID extracted from fixed-length body`() {
        val ms949 = Charset.forName("MS949")
        val expectedUuid = "550e8400-e29b-41d4-a716-446655440003"
        val telegramText = "0068IF_ACCT_01${expectedUuid}홍길동계좌조회"
        val rawTelegram = telegramText.toByteArray(ms949)

        val responseBytes = webTestClient().post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(rawTelegram)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .returnResult()
            .responseBody!!

        assertContentEquals(rawTelegram, responseBytes)

        val records = pollRecords(2)
        assertEquals(2, records.size)

        val reqNode = objectMapper.readTree(records[0].value())
        val resNode = objectMapper.readTree(records[1].value())

        assertEquals(expectedUuid, reqNode["uuid"].asString())
        assertEquals(expectedUuid, resNode["uuid"].asString())
        assertEquals("req", reqNode["type"].asString())
        assertEquals(telegramText, reqNode["body"].asString())
        assertEquals("res", resNode["type"].asString())
        assertEquals(telegramText, resNode["body"].asString())
    }

    @Test
    fun `publishes paired req and res logs with header UUID when route is not found`() {
        val expectedUuid = "550e8400-e29b-41d4-a716-446655440004"

        webTestClient().get()
            .uri("/REST/missing")
            .header("X-Interface-Id", "IF_DOES_NOT_EXIST")
            .header("X-Uuid", expectedUuid)
            .exchange()
            .expectStatus().isNotFound

        val records = pollRecords(2)
        assertEquals(2, records.size)

        val reqNode = objectMapper.readTree(records[0].value())
        val resNode = objectMapper.readTree(records[1].value())

        assertEquals(expectedUuid, reqNode["uuid"].asString())
        assertEquals(expectedUuid, resNode["uuid"].asString())
        assertEquals("req", reqNode["type"].asString())
        assertEquals("res", resNode["type"].asString())
        assertTrue(resNode["body"].asString().contains("IF_DOES_NOT_EXIST"))
    }

    companion object {
        private lateinit var downstreamServer: DisposableServer

        @JvmStatic
        @BeforeAll
        fun startDownstreamServer() {
            downstreamServer = HttpServer.create()
                .port(0)
                .route { routes ->
                    routes.post("/backend-a") { req, res ->
                        req.receive().aggregate().asByteArray().flatMap { body ->
                            res.sendByteArray(Mono.just(body)).then()
                        }
                    }
                    routes.post("/orders") { req, res ->
                        req.receive().aggregate().asString().flatMap {
                            res.header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                                .sendString(Mono.just("""{"status":"CREATED","orderId":"ORD-77"}"""))
                                .then()
                        }
                    }
                    routes.get("/ping") { _, res ->
                        res.header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                            .sendString(Mono.just("""{"ok":true}"""))
                            .then()
                    }
                }
                .bindNow()
        }

        @JvmStatic
        @AfterAll
        fun stopDownstreamServer() {
            if (::downstreamServer.isInitialized) {
                downstreamServer.disposeNow()
            }
        }

        @JvmStatic
        @DynamicPropertySource
        fun registerDynamicProperties(registry: DynamicPropertyRegistry) {
            val port = downstreamServer.port()
            registry.add("eai.gateway.root-path") { "/" }
            registry.add("eai.gateway.header.interface-id-offset") { 4 }
            registry.add("eai.gateway.header.interface-id-length") { 10 }
            registry.add("eai.gateway.header.uuid-offset") { 14 }
            registry.add("eai.gateway.header.uuid-length") { 36 }
            registry.add("eai.gateway.header.charset") { "MS949" }
            registry.add("eai.gateway.routes.IF_ACCT_01") { "http://localhost:$port/backend-a" }
            registry.add("eai.gateway.routes.IF_REST_LOG") { "http://localhost:$port" }
        }
    }
}
