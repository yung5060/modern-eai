package com.eai.gateway

import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalManagementPort
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.http.MediaType
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Mono
import reactor.netty.DisposableServer
import reactor.netty.http.server.HttpServer
import java.nio.charset.Charset
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals

/**
 * End-to-end test verifying that EAI routing properties are fetched from an external
 * Spring Cloud Config Server at startup and reloaded live via POST /actuator/refresh
 * on the separate management port.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "management.server.port=0",
        "spring.cloud.config.fail-fast=true",
        "eai.gateway.kafka.enabled=false",
    ],
)
class EaiConfigServerIntegrationTest {

    @LocalServerPort
    private var gatewayPort: Int = 0

    @LocalManagementPort
    private var managementPort: Int = 0

    private fun webTestClient(port: Int): WebTestClient = WebTestClient.bindToServer()
        .baseUrl("http://localhost:$port")
        .build()

    @Test
    fun `loads routes from external Config Server and applies live updates on actuator refresh`() {
        val ms949 = Charset.forName("MS949")
        val telegram1 = "0068IF_REMOTE1550e8400-e29b-41d4-a716-446655440021홍길동".toByteArray(ms949)
        val telegram2 = "0068IF_REMOTE2550e8400-e29b-41d4-a716-446655440022이순신".toByteArray(ms949)

        assertEquals("routeInfo", lastRequestedProfile.get())

        // 1. Initial route loaded from Config Server maps IF_REMOTE1 -> backend-a
        val initialResponse = webTestClient(gatewayPort).post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(telegram1)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "backend-a")
            .expectBody()
            .returnResult()
            .responseBody!!
        assertContentEquals(telegram1, initialResponse)

        // IF_REMOTE2 is not yet present in Config Server
        webTestClient(gatewayPort).post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(telegram2)
            .exchange()
            .expectStatus().isNotFound

        // 2. Update remote Config Server response: move IF_REMOTE1 -> backend-b and add IF_REMOTE2 -> backend-b
        val backendPort = downstreamServer.port()
        configServerPayload.set(
            buildConfigServerJson(
                routes = mapOf(
                    "IF_REMOTE1" to "http://localhost:$backendPort/backend-b",
                    "IF_REMOTE2" to "http://localhost:$backendPort/backend-b",
                ),
            ),
        )

        // 3. Trigger live refresh via Actuator on the management port
        webTestClient(managementPort).post()
            .uri("/actuator/refresh")
            .exchange()
            .expectStatus().isOk

        // 4. Verify live routing reflects updated Config Server routes without restarting
        webTestClient(gatewayPort).post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(telegram1)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "backend-b")

        val refreshedResponse2 = webTestClient(gatewayPort).post()
            .uri("/")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(telegram2)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals("X-Backend", "backend-b")
            .expectBody()
            .returnResult()
            .responseBody!!
        assertContentEquals(telegram2, refreshedResponse2)
    }

    companion object {
        private lateinit var downstreamServer: DisposableServer
        private lateinit var mockConfigServer: DisposableServer
        private val configServerPayload = AtomicReference<String>()
        private val lastRequestedProfile = AtomicReference<String>()

        @JvmStatic
        @BeforeAll
        fun startServers() {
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
                }
                .bindNow()

            val backendPort = downstreamServer.port()
            configServerPayload.set(
                buildConfigServerJson(
                    routes = mapOf(
                        "IF_REMOTE1" to "http://localhost:$backendPort/backend-a",
                    ),
                ),
            )

            mockConfigServer = HttpServer.create()
                .port(0)
                .route { routes ->
                    routes.get("/EaiGateway/{profile}") { req, res ->
                        lastRequestedProfile.set(req.param("profile"))
                        res.header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                            .sendString(Mono.fromSupplier { configServerPayload.get() })
                            .then()
                    }
                    routes.get("/EaiGateway/{profile}/{label}") { req, res ->
                        lastRequestedProfile.set(req.param("profile"))
                        res.header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                            .sendString(Mono.fromSupplier { configServerPayload.get() })
                            .then()
                    }
                }
                .bindNow()

            System.setProperty("CONFIG_SERVER_URI", "http://localhost:${mockConfigServer.port()}")
        }

        @JvmStatic
        @AfterAll
        fun stopServers() {
            System.clearProperty("CONFIG_SERVER_URI")
            if (::mockConfigServer.isInitialized) {
                mockConfigServer.disposeNow()
            }
            if (::downstreamServer.isInitialized) {
                downstreamServer.disposeNow()
            }
        }

        private fun buildConfigServerJson(routes: Map<String, String>): String {
            val routeEntries = routes.entries.joinToString(",\n") { (id, uri) ->
                """        "eai.gateway.routes.$id": "$uri""""
            }
            return """
                {
                  "name": "EaiGateway",
                  "profiles": ["routeInfo"],
                  "label": null,
                  "version": "test-v1",
                  "state": null,
                  "propertySources": [
                    {
                      "name": "mock-config-repo/EaiGateway-routeInfo.yaml",
                      "source": {
                $routeEntries
                      }
                    },
                    {
                      "name": "mock-config-repo/EaiGateway.yaml",
                      "source": {
                        "eai.gateway.header.interface-id-offset": 4,
                        "eai.gateway.header.interface-id-length": 10,
                        "eai.gateway.header.uuid-offset": 14,
                        "eai.gateway.header.uuid-length": 36,
                        "eai.gateway.header.charset": "MS949"
                      }
                    }
                  ]
                }
            """.trimIndent()
        }
    }
}
