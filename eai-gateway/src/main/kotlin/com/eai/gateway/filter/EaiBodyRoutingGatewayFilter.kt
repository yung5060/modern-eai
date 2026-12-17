package com.eai.gateway.filter

import com.eai.gateway.config.EaiGatewayProperties
import com.eai.gateway.logging.GatewayBodyUtils
import com.eai.gateway.logging.GatewayLogEvent
import com.eai.gateway.logging.GatewayLogPublisher
import com.eai.gateway.routing.EaiRouteResolver
import com.eai.gateway.routing.FixedLengthInterfaceIdExtractor
import com.eai.gateway.routing.FixedLengthUuidExtractor
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.reactor.mono
import org.slf4j.LoggerFactory
import org.springframework.cloud.gateway.filter.GatewayFilter
import org.springframework.cloud.gateway.filter.GatewayFilterChain
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Component
import org.springframework.web.server.ResponseStatusException
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Mono

/**
 * Route-scoped [GatewayFilter] (intentionally NOT a GlobalFilter) that inspects a fixed-length
 * byte payload, extracts the EAI interface ID and transaction UUID from the body, logs the
 * request payload when Kafka logging is enabled, resolves the downstream URI, and replays the
 * exact unmodified raw bytes to the target system.
 */
@Component
class EaiBodyRoutingGatewayFilter(
    private val properties: EaiGatewayProperties,
    private val interfaceIdExtractor: FixedLengthInterfaceIdExtractor,
    private val uuidExtractor: FixedLengthUuidExtractor,
    private val routeResolver: EaiRouteResolver,
    private val logPublisher: GatewayLogPublisher,
) : GatewayFilter {

    private val log = LoggerFactory.getLogger(javaClass)

    override fun filter(exchange: ServerWebExchange, chain: GatewayFilterChain): Mono<Void> = mono<Void> {
        val bodyBytes = GatewayBodyUtils.readRawBodyBytes(exchange)
        val uuid = uuidExtractor.extract(bodyBytes)
        exchange.attributes[EaiKafkaLoggingGatewayFilter.EAI_LOG_UUID_ATTR] = uuid

        if (properties.kafka.enabled) {
            val requestBodyText = GatewayBodyUtils.decodeBody(
                bytes = bodyBytes,
                headers = exchange.request.headers,
                fallbackCharset = properties.header.resolvedCharset(),
            )
            logPublisher.publish(
                GatewayLogEvent(
                    uuid = uuid,
                    type = GatewayLogEvent.TYPE_REQUEST,
                    body = requestBodyText,
                ),
            )
        }

        val interfaceId = interfaceIdExtractor.extract(bodyBytes)
        val targetUri = routeResolver.resolve(interfaceId)
            ?: throw ResponseStatusException(
                HttpStatus.NOT_FOUND,
                "No EAI route configured for interfaceId='$interfaceId'",
            )

        log.debug("Routing EAI request uuid={} interfaceId={} -> {}", uuid, interfaceId, targetUri)

        exchange.attributes[EAI_INTERFACE_ID_ATTR] = interfaceId
        exchange.attributes[ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR] = targetUri

        val cachedRequest = GatewayBodyUtils.replayableRequest(exchange, bodyBytes)
        val mutatedExchange = exchange.mutate().request(cachedRequest).build()
        chain.filter(mutatedExchange).awaitSingleOrNull()
    }

    companion object {
        const val EAI_INTERFACE_ID_ATTR = "eai.interfaceId"
    }
}
