package com.eai.configserver

import org.eclipse.jgit.api.Git
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.web.client.RestClient
import tools.jackson.databind.ObjectMapper
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.ExperimentalPathApi
import kotlin.io.path.deleteRecursively
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EaiConfigServerApplicationTests {

	@LocalServerPort
	private var port: Int = 0

	@Autowired
	private lateinit var objectMapper: ObjectMapper

	private fun restClient(): RestClient = RestClient.create("http://localhost:$port")

	@Test
	fun `serves EaiGateway default properties from git config-properties directory`() {
		val body = restClient().get()
			.uri("/EaiGateway/default")
			.retrieve()
			.body(String::class.java)

		assertNotNull(body)
		val root = objectMapper.readTree(body)
		assertEquals("EaiGateway", root["name"].asString())

		val sources = root["propertySources"]
		val eaiGatewaySource = sources.firstOrNull { it["name"].asString().endsWith("EaiGateway.yaml") }
		assertNotNull(eaiGatewaySource, "Expected EaiGateway.yaml in propertySources, got: $body")

		val source = eaiGatewaySource["source"]
		assertEquals("/", source["eai.gateway.root-path"].asString())
		assertEquals("MS949", source["eai.gateway.header.charset"].asString())
		assertEquals(10, source["eai.gateway.header.uuid-offset"].asInt())
		assertEquals(36, source["eai.gateway.header.uuid-length"].asInt())
		assertEquals("/REST", source["eai.gateway.rest.path-prefix"].asString())
		assertEquals("X-Interface-Id", source["eai.gateway.rest.interface-id-header"].asString())
		assertEquals("X-Uuid", source["eai.gateway.rest.uuid-header"].asString())
		assertEquals("gateway-logs", source["eai.gateway.kafka.topic"].asString())
	}

	@Test
	fun `serves EaiGateway routeInfo profile properties alongside default properties from git`() {
		val body = restClient().get()
			.uri("/EaiGateway/routeInfo")
			.retrieve()
			.body(String::class.java)

		assertNotNull(body)
		val root = objectMapper.readTree(body)
		val sources = root["propertySources"]
		val sourceNames = sources.toList().map { it["name"].asString() }

		assertTrue(
			sourceNames.any { it.endsWith("EaiGateway-routeInfo.yaml") },
			"Expected EaiGateway-routeInfo.yaml in propertySources, got: $sourceNames",
		)
		assertTrue(
			sourceNames.any { it.endsWith("EaiGateway.yaml") },
			"Expected EaiGateway.yaml in propertySources, got: $sourceNames",
		)

		val routeInfoSource = sources.first { it["name"].asString().endsWith("EaiGateway-routeInfo.yaml") }["source"]
		assertEquals("http://core-banking:8081/eai/account", routeInfoSource["eai.gateway.routes.IF_ACCT_01"].asString())
		assertEquals("http://card-system:8082/eai/card", routeInfoSource["eai.gateway.routes.IF_CARD_02"].asString())
		assertEquals("http://rest-service:8083/api", routeInfoSource["eai.gateway.routes.IF_REST_01"].asString())
		assertEquals("https://www.swapi.tech/api/people", routeInfoSource["eai.gateway.routes.IF_SWAPI01"].asString())
	}

	companion object {
		private lateinit var tempGitRepoDir: Path

		@OptIn(ExperimentalPathApi::class)
		@JvmStatic
		@BeforeAll
		fun createTempGitRepo() {
			val tmpBase = Path.of("build/tmp").toAbsolutePath().normalize()
			Files.createDirectories(tmpBase)
			tempGitRepoDir = Files.createTempDirectory(tmpBase, "eai-config-git-test-").toRealPath()
			val targetConfigDir = tempGitRepoDir.resolve("config-properties")
			Files.createDirectories(targetConfigDir)

			val sourceConfigDir = Path.of("../config-properties").toAbsolutePath().normalize()
			Files.copy(sourceConfigDir.resolve("EaiGateway.yaml"), targetConfigDir.resolve("EaiGateway.yaml"))
			Files.copy(
				sourceConfigDir.resolve("EaiGateway-routeInfo.yaml"),
				targetConfigDir.resolve("EaiGateway-routeInfo.yaml"),
			)

			Git.init()
				.setDirectory(tempGitRepoDir.toFile())
				.setInitialBranch("main")
				.call()
				.use { git ->
					git.add().addFilepattern(".").call()
					git.commit()
						.setSign(false)
						.setAuthor("test", "test@example.com")
						.setMessage("Add EaiGateway config properties")
						.call()
				}
		}

		@OptIn(ExperimentalPathApi::class)
		@JvmStatic
		@AfterAll
		fun cleanupTempGitRepo() {
			if (::tempGitRepoDir.isInitialized) {
				runCatching { tempGitRepoDir.deleteRecursively() }
			}
		}

		@JvmStatic
		@DynamicPropertySource
		fun overrideGitUri(registry: DynamicPropertyRegistry) {
			registry.add("spring.cloud.config.server.git.uri") { tempGitRepoDir.toUri().toString() }
		}
	}
}
