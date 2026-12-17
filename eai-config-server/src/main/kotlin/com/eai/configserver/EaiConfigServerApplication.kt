package com.eai.configserver

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.cloud.config.server.EnableConfigServer

@EnableConfigServer
@SpringBootApplication
class EaiConfigServerApplication

fun main(args: Array<String>) {
	runApplication<EaiConfigServerApplication>(*args)
}
