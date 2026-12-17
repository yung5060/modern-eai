package com.eai.gateway.logging

import com.eai.gateway.config.EaiGatewayProperties
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import tools.jackson.databind.ObjectMapper

interface GatewayLogPublisher {
    fun publish(event: GatewayLogEvent)
}

/**
 * Publishes [GatewayLogEvent] records as plain JSON strings (keyed by UUID) to Kafka
 * without Schema Registry. Dispatches sends onto a single-threaded non-blocking scheduler
 * so Kafka I/O never blocks Netty event loops while preserving `req` -> `res` publish order.
 */
@Component
class KafkaGatewayLogPublisher(
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val objectMapper: ObjectMapper,
    private val properties: EaiGatewayProperties,
) : GatewayLogPublisher {

    private val log = LoggerFactory.getLogger(javaClass)
    private val publishScheduler = Schedulers.newSingle("kafka-log-publisher", true)

    override fun publish(event: GatewayLogEvent) {
        if (!properties.kafka.enabled) {
            return
        }

        val topic = properties.kafka.topic
        val jsonPayload = objectMapper.writeValueAsString(event)

        Mono.fromRunnable<Unit> {
            kafkaTemplate.send(topic, event.uuid, jsonPayload).whenComplete { _, ex ->
                if (ex != null) {
                    log.warn("Failed to publish gateway log uuid={} type={} to topic={}", event.uuid, event.type, topic, ex)
                } else {
                    log.debug("Published gateway log uuid={} type={} to topic={}", event.uuid, event.type, topic)
                }
            }
        }
            .subscribeOn(publishScheduler)
            .subscribe(
                {},
                { ex ->
                    log.warn("Failed to initiate Kafka send uuid={} type={} to topic={}", event.uuid, event.type, topic, ex)
                },
            )
    }

    @PreDestroy
    fun shutdown() {
        publishScheduler.dispose()
    }
}
