package com.eai.gateway.filter

import com.eai.gateway.config.EaiGatewayProperties
import com.eai.gateway.logging.GatewayBodyUtils
import com.eai.gateway.logging.GatewayLogEvent
import com.eai.gateway.logging.GatewayLogPublisher
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.reactor.mono
import org.reactivestreams.Publisher
import org.springframework.cloud.gateway.filter.GatewayFilter
import org.springframework.cloud.gateway.filter.GatewayFilterChain
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.core.io.buffer.DataBufferUtils
import org.springframework.http.server.reactive.ServerHttpResponseDecorator
import org.springframework.stereotype.Component
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.nio.charset.Charset
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Route-scoped [GatewayFilter] (registered before [org.springframework.cloud.gateway.filter.NettyWriteResponseFilter])
 * that captures the HTTP response body without altering forwarded bytes and publishes a plain JSON
 * `res` event correlated by the UUID extracted into [EAI_LOG_UUID_ATTR] by the route's routing filter.
 */
@Component
class EaiKafkaLoggingGatewayFilter(
    private val properties: EaiGatewayProperties,
    private val logPublisher: GatewayLogPublisher,
) : GatewayFilter {

    override fun filter(exchange: ServerWebExchange, chain: GatewayFilterChain): Mono<Void> {
        if (!properties.kafka.enabled) {
            return chain.filter(exchange)
        }

        return mono<Void> {
            val fallbackCharset = if (exchange.request.uri.rawPath == properties.rootPath) {
                properties.header.resolvedCharset()
            } else {
                Charsets.UTF_8
            }

            val responseLogged = AtomicBoolean(false)
            val decoratedResponse = CapturingResponseDecorator(
                exchange = exchange,
                fallbackCharset = fallbackCharset,
                responseLogged = responseLogged,
            )

            val mutatedExchange = exchange.mutate()
                .response(decoratedResponse)
                .build()

            try {
                chain.filter(mutatedExchange).awaitSingleOrNull()
            } catch (ex: Throwable) {
                val uuid = mutatedExchange.attributes[EAI_LOG_UUID_ATTR] as? String
                if (uuid != null && responseLogged.compareAndSet(false, true)) {
                    logPublisher.publish(
                        GatewayLogEvent(
                            uuid = uuid,
                            type = GatewayLogEvent.TYPE_RESPONSE,
                            body = ex.message.orEmpty(),
                        ),
                    )
                }
                throw ex
            }
        }
    }

    private inner class CapturingResponseDecorator(
        private val exchange: ServerWebExchange,
        private val fallbackCharset: Charset,
        private val responseLogged: AtomicBoolean,
    ) : ServerHttpResponseDecorator(exchange.response) {

        override fun writeWith(body: Publisher<out DataBuffer>): Mono<Void> {
            return DataBufferUtils.join(Flux.from(body))
                .defaultIfEmpty(bufferFactory().allocateBuffer(0))
                .flatMap { dataBuffer ->
                    val responseBytes = try {
                        ByteArray(dataBuffer.readableByteCount()).also { dataBuffer.read(it) }
                    } finally {
                        DataBufferUtils.release(dataBuffer)
                    }

                    val uuid = exchange.attributes[EAI_LOG_UUID_ATTR] as? String
                    if (uuid != null && responseLogged.compareAndSet(false, true)) {
                        val responseBodyText = GatewayBodyUtils.decodeBody(responseBytes, headers, fallbackCharset)
                        logPublisher.publish(
                            GatewayLogEvent(
                                uuid = uuid,
                                type = GatewayLogEvent.TYPE_RESPONSE,
                                body = responseBodyText,
                            ),
                        )
                    }

                    if (responseBytes.isEmpty()) {
                        super.writeWith(Flux.empty())
                    } else {
                        super.writeWith(Mono.just(bufferFactory().wrap(responseBytes)))
                    }
                }
        }

        override fun writeAndFlushWith(body: Publisher<out Publisher<out DataBuffer>>): Mono<Void> {
            return writeWith(Flux.from(body).flatMapSequential { it })
        }

        override fun setComplete(): Mono<Void> {
            val uuid = exchange.attributes[EAI_LOG_UUID_ATTR] as? String
            if (uuid != null && responseLogged.compareAndSet(false, true)) {
                logPublisher.publish(
                    GatewayLogEvent(
                        uuid = uuid,
                        type = GatewayLogEvent.TYPE_RESPONSE,
                        body = "",
                    ),
                )
            }
            return super.setComplete()
        }
    }

    companion object {
        const val EAI_LOG_UUID_ATTR = "eai.logUuid"
    }
}
