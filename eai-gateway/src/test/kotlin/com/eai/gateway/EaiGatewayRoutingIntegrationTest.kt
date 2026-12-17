package com.eai.gateway

import com.eai.gateway.filter.EaiBodyRoutingGatewayFilter
import com.eai.gateway.filter.EaiKafkaLoggingGatewayFilter
import com.eai.gateway.filter.EaiRestHeaderRoutingGatewayFilter
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalManagementPort
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.cloud.gateway.filter.GlobalFilter
import org.springframework.http.MediaType
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Mono
import reactor.netty.DisposableServer
import reactor.netty.http.server.HttpServer
import java.nio.charset.Charset
import kotlin.test.assertContentEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "management.server.port=0",
        "spring.cloud.config.enabled=false",
        "eai.gateway.kafka.enabled=false",
    ],
)
class EaiGatewayRoutingIntegrationTest {

    @LocalServerPort
    private var gatewayPort: Int = 0

    @LocalManagementPort
    private var managementPort: Int = 0

    @Autowired
    private lateinit var globalFilters: List<GlobalFilter>

    private fun webTestClient(port: Int = gatewayPort): WebTestClient = WebTestClient.bindToServer()
        .baseUrl("http://localhost:$port")
        .build()

    @Test
    fun `body and rest routing filters are not registered as GlobalFilters`() {
        assertFalse(
            globalFilters.any {
                it is EaiBodyRoutingGatewayFilter ||
                    it is EaiRestHeaderRoutingGatewayFilter ||
                    it is EaiKafkaLoggingGatewayFilter
            },
            "EAI routing and logging filters must be route-scoped, not GlobalFilters",
        )
    }

    @Test
    fun `routes root path POST to backend A based on MS949 fixed-length body and preserves exact raw bytes`() {
        val ms949 = Charset.forName("MS949")
        val rawTelegram = "0068IF_ACCT_01550e8400-e29b-41d4-a716-446655440001홍길동계좌조회".toByteArray(ms949)

        val responseBytes = webTestClient().post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(rawTelegram)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "backend-a")
            .expectBody()
            .returnResult()
            .responseBody!!

        assertContentEquals(rawTelegram, responseBytes)
    }

    @Test
    fun `routes root path POST to backend B when interfaceId matches second route`() {
        val ms949 = Charset.forName("MS949")
        val rawTelegram = "0068IF_CARD_02550e8400-e29b-41d4-a716-446655440002카드승인요청".toByteArray(ms949)

        val responseBytes = webTestClient().post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(rawTelegram)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "backend-b")
            .expectBody()
            .returnResult()
            .responseBody!!

        assertContentEquals(rawTelegram, responseBytes)
    }

    @Test
    fun `returns 404 when interfaceId is not configured in route table`() {
        val rawTelegram = "0068IF_UNKNOWN550e8400-e29b-41d4-a716-446655440003payload".toByteArray(Charsets.UTF_8)

        webTestClient().post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(rawTelegram)
            .exchange()
            .expectStatus().isNotFound
    }

    @Test
    fun `returns 400 when fixed-length body is too short`() {
        webTestClient().post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue("SHORT".toByteArray(Charsets.UTF_8))
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `routes REST GET using interfaceId header, strips REST prefix, and appends remaining path and query`() {
        webTestClient().get()
            .uri("/REST/v1/accounts/123?active=true")
            .header("X-Interface-Id", "IF_REST_API")
            .header("X-Uuid", "550e8400-e29b-41d4-a716-446655440010")
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "rest-api")
            .expectBody(String::class.java)
            .isEqualTo("/rest-service/v1/accounts/123?active=true")
    }

    @Test
    fun `routes REST POST to root base URI with remaining path and unmodified JSON body`() {
        val jsonBody = """{"orderId":"ORD-100","amount":50000}"""

        webTestClient().post()
            .uri("/REST/orders")
            .header("X-Interface-Id", "IF_REST_ROOT")
            .header("X-Uuid", "550e8400-e29b-41d4-a716-446655440011")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonBody)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "rest-orders")
            .expectBody(String::class.java)
            .isEqualTo(jsonBody)
    }

    @Test
    fun `returns 400 when REST request is missing interfaceId header`() {
        webTestClient().get()
            .uri("/REST/v1/accounts/123")
            .header("X-Uuid", "550e8400-e29b-41d4-a716-446655440012")
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `returns 400 when REST request is missing uuid header`() {
        webTestClient().get()
            .uri("/REST/v1/accounts/123")
            .header("X-Interface-Id", "IF_REST_API")
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `returns 404 when REST interfaceId header is not configured in route table`() {
        webTestClient().get()
            .uri("/REST/v1/accounts/123")
            .header("X-Interface-Id", "IF_REST_UNKNOWN")
            .header("X-Uuid", "550e8400-e29b-41d4-a716-446655440013")
            .exchange()
            .expectStatus().isNotFound
    }

    @Test
    fun `actuator health is exposed on a separate management port and not on the gateway port`() {
        assertNotEquals(gatewayPort, managementPort)

        webTestClient(managementPort).get()
            .uri("/actuator/health")
            .exchange()
            .expectStatus().isOk

        webTestClient(gatewayPort).get()
            .uri("/actuator/health")
            .exchange()
            .expectStatus().isNotFound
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
                            res.header("X-Backend", "backend-a")
                                .sendByteArray(Mono.just(body))
                                .then()
                        }
                    }
                    routes.post("/backend-b") { req, res ->
                        req.receive().aggregate().asByteArray().flatMap { body ->
                            res.header("X-Backend", "backend-b")
                                .sendByteArray(Mono.just(body))
                                .then()
                        }
                    }
                    routes.get("/rest-service/v1/accounts/{id}") { req, res ->
                        res.header("X-Backend", "rest-api")
                            .sendString(Mono.just(req.uri()))
                            .then()
                    }
                    routes.post("/orders") { req, res ->
                        req.receive().aggregate().asString().flatMap { body ->
                            res.header("X-Backend", "rest-orders")
                                .sendString(Mono.just(body))
                                .then()
                        }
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
            registry.add("eai.gateway.routes.IF_CARD_02") { "http://localhost:$port/backend-b" }
            registry.add("eai.gateway.routes.IF_REST_API") { "http://localhost:$port/rest-service/" }
            registry.add("eai.gateway.routes.IF_REST_ROOT") { "http://localhost:$port" }
        }
    }
}
