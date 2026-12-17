package com.eai.gateway.logging

import com.github.luben.zstd.ZstdInputStream
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.brotli.dec.BrotliInputStream
import org.slf4j.LoggerFactory
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.core.io.buffer.DataBufferUtils
import org.springframework.http.HttpHeaders
import org.springframework.http.server.reactive.ServerHttpRequestDecorator
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Flux
import java.io.ByteArrayInputStream
import java.nio.charset.Charset
import java.util.zip.GZIPInputStream
import java.util.zip.Inflater
import java.util.zip.InflaterInputStream

internal object GatewayBodyUtils {

    private val log = LoggerFactory.getLogger(javaClass)

    suspend fun readRawBodyBytes(exchange: ServerWebExchange): ByteArray {
        val dataBuffer = DataBufferUtils.join(exchange.request.body).awaitSingleOrNull()
            ?: return ByteArray(0)
        return try {
            ByteArray(dataBuffer.readableByteCount()).also { dataBuffer.read(it) }
        } finally {
            DataBufferUtils.release(dataBuffer)
        }
    }

    fun decodeBody(bytes: ByteArray, headers: HttpHeaders, fallbackCharset: Charset): String {
        if (bytes.isEmpty()) {
            return ""
        }
        val encodings = headers.getOrEmpty(HttpHeaders.CONTENT_ENCODING)
            .flatMap { it.split(",") }
            .map { it.trim().lowercase() }
            .filter { it.isNotEmpty() && it != "identity" }

        // Per RFC 9110, multiple Content-Encoding values are applied in order, so decode in reverse order.
        val effectiveBytes = encodings.asReversed().fold(bytes) { current, encoding ->
            decompress(current, encoding)
        }
        val charset = headers.contentType?.charset ?: fallbackCharset
        return String(effectiveBytes, charset)
    }

    private fun decompress(bytes: ByteArray, encoding: String): ByteArray = runCatching {
        when (encoding) {
            "gzip", "x-gzip" -> GZIPInputStream(ByteArrayInputStream(bytes)).use { it.readBytes() }
            "br" -> BrotliInputStream(ByteArrayInputStream(bytes)).use { it.readBytes() }
            "zstd" -> ZstdInputStream(ByteArrayInputStream(bytes)).use { it.readBytes() }
            "deflate" -> inflate(bytes)
            else -> {
                log.debug("Unsupported Content-Encoding '{}' for body logging; using raw bytes", encoding)
                bytes
            }
        }
    }.onFailure { ex ->
        log.debug("Failed to decompress Content-Encoding '{}' for logging; falling back to raw bytes", encoding, ex)
    }.getOrDefault(bytes)

    private fun inflate(bytes: ByteArray): ByteArray = runCatching {
        val inflater = Inflater(false)
        try {
            InflaterInputStream(ByteArrayInputStream(bytes), inflater).use { it.readBytes() }
        } finally {
            inflater.end()
        }
    }.getOrElse {
        val rawInflater = Inflater(true)
        try {
            InflaterInputStream(ByteArrayInputStream(bytes), rawInflater).use { it.readBytes() }
        } finally {
            rawInflater.end()
        }
    }

    fun replayableRequest(exchange: ServerWebExchange, bodyBytes: ByteArray): ServerHttpRequestDecorator =
        object : ServerHttpRequestDecorator(exchange.request) {
            override fun getBody(): Flux<DataBuffer> = if (bodyBytes.isEmpty()) {
                Flux.empty()
            } else {
                Flux.defer {
                    Flux.just(exchange.response.bufferFactory().wrap(bodyBytes))
                }
            }
        }
}
