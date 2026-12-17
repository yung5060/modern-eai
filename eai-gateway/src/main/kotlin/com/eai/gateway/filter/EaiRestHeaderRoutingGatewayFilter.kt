package com.eai.gateway.filter

import com.eai.gateway.config.EaiGatewayProperties
import com.eai.gateway.logging.GatewayBodyUtils
import com.eai.gateway.logging.GatewayLogEvent
import com.eai.gateway.logging.GatewayLogPublisher
import com.eai.gateway.routing.EaiRouteResolver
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
import org.springframework.web.util.UriComponentsBuilder
import reactor.core.publisher.Mono
import java.net.URI

/**
 * Route-scoped [GatewayFilter] (intentionally NOT a GlobalFilter) for the `/REST` path.
 * Extracts the transaction UUID and EAI interface ID from configurable HTTP headers,
 * logs the request body when Kafka logging is enabled, resolves the downstream base URI,
 * strips the `/REST` prefix from the incoming path, and appends the remaining path and query string.
 */
@Component
class EaiRestHeaderRoutingGatewayFilter(
    private val properties: EaiGatewayProperties,
    private val routeResolver: EaiRouteResolver,
    private val logPublisher: GatewayLogPublisher,
) : GatewayFilter {

    private val log = LoggerFactory.getLogger(javaClass)

    override fun filter(exchange: ServerWebExchange, chain: GatewayFilterChain): Mono<Void> = mono<Void> {
        val uuidHeaderName = properties.rest.uuidHeader
        val uuid = exchange.request.headers.getFirst(uuidHeaderName)?.trim()
            ?.takeIf { it.isNotEmpty() }
            ?: throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Missing or blank required HTTP header '$uuidHeaderName'",
            )
        exchange.attributes[EaiKafkaLoggingGatewayFilter.EAI_LOG_UUID_ATTR] = uuid

        val targetExchange = if (properties.kafka.enabled) {
            val requestBytes = GatewayBodyUtils.readRawBodyBytes(exchange)
            val requestBodyText = GatewayBodyUtils.decodeBody(
                bytes = requestBytes,
                headers = exchange.request.headers,
                fallbackCharset = Charsets.UTF_8,
            )
            logPublisher.publish(
                GatewayLogEvent(
                    uuid = uuid,
                    type = GatewayLogEvent.TYPE_REQUEST,
                    body = requestBodyText,
                ),
            )
            exchange.mutate()
                .request(GatewayBodyUtils.replayableRequest(exchange, requestBytes))
                .build()
        } else {
            exchange
        }

        val headerName = properties.rest.interfaceIdHeader
        val interfaceId = exchange.request.headers.getFirst(headerName)?.trim()
            ?.takeIf { it.isNotEmpty() }
            ?: throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Missing or blank required HTTP header '$headerName'",
            )

        val baseTargetUri = routeResolver.resolve(interfaceId)
            ?: throw ResponseStatusException(
                HttpStatus.NOT_FOUND,
                "No EAI route configured for interfaceId='$interfaceId'",
            )

        val finalTargetUri = buildTargetUri(
            baseUri = baseTargetUri,
            requestUri = exchange.request.uri,
            pathPrefix = properties.rest.pathPrefix,
        )

        log.debug(
            "Routing REST EAI request uuid={} interfaceId={} {} -> {}",
            uuid,
            interfaceId,
            exchange.request.uri.rawPath,
            finalTargetUri,
        )

        targetExchange.attributes[EaiBodyRoutingGatewayFilter.EAI_INTERFACE_ID_ATTR] = interfaceId
        targetExchange.attributes[ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR] = finalTargetUri

        chain.filter(targetExchange).awaitSingleOrNull()
    }

    internal fun buildTargetUri(baseUri: URI, requestUri: URI, pathPrefix: String): URI {
        val normalizedPrefix = pathPrefix.trimEnd('/')
        val rawRequestPath = requestUri.rawPath.orEmpty()
        val remainingPath = when {
            rawRequestPath == normalizedPrefix -> ""
            rawRequestPath.startsWith("$normalizedPrefix/") -> rawRequestPath.removePrefix(normalizedPrefix)
            else -> rawRequestPath
        }

        val basePath = baseUri.rawPath.orEmpty().trimEnd('/')
        val combinedPath = when {
            basePath.isEmpty() && remainingPath.isEmpty() -> "/"
            remainingPath.isEmpty() -> basePath
            else -> basePath + remainingPath
        }

        val combinedQuery = listOfNotNull(
            baseUri.rawQuery?.takeIf { it.isNotEmpty() },
            requestUri.rawQuery?.takeIf { it.isNotEmpty() },
        ).joinToString("&").ifEmpty { null }

        return UriComponentsBuilder.fromUri(baseUri)
            .replacePath(combinedPath)
            .replaceQuery(combinedQuery)
            .build(true)
            .toUri()
    }
}
