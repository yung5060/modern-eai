package com.eai.gateway

import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest

@SpringBootTest(
	properties = [
		"spring.cloud.config.enabled=false",
		"eai.gateway.kafka.enabled=false",
	],
)
class ModernEaiApplicationTests {

	@Test
	fun contextLoads() {
	}

}
