package com.eai.gateway

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class EaiGatewayApplication

fun main(args: Array<String>) {
	runApplication<EaiGatewayApplication>(*args)
}
