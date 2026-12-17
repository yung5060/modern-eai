package com.eai.gateway.logging

import com.github.luben.zstd.Zstd
import org.junit.jupiter.api.Test
import org.springframework.http.HttpHeaders
import java.io.ByteArrayOutputStream
import java.util.Base64
import java.util.zip.DeflaterOutputStream
import java.util.zip.GZIPOutputStream
import kotlin.test.assertEquals

class GatewayBodyUtilsTest {

    @Test
    fun `decodes gzip compressed body`() {
        val original = """{"message":"ok","name":"Luke Skywalker"}"""
        val compressed = ByteArrayOutputStream().use { baos ->
            GZIPOutputStream(baos).use { it.write(original.toByteArray(Charsets.UTF_8)) }
            baos.toByteArray()
        }
        val headers = HttpHeaders().apply { set(HttpHeaders.CONTENT_ENCODING, "gzip") }

        assertEquals(original, GatewayBodyUtils.decodeBody(compressed, headers, Charsets.UTF_8))
    }

    @Test
    fun `decodes brotli compressed body`() {
        // Pre-compressed Brotli bytes for {"ok":true}
        val brotliBytes = Base64.getDecoder().decode("CwWAeyJvayI6dHJ1ZX0D")
        val headers = HttpHeaders().apply { set(HttpHeaders.CONTENT_ENCODING, "br") }

        assertEquals("""{"ok":true}""", GatewayBodyUtils.decodeBody(brotliBytes, headers, Charsets.UTF_8))
    }

    @Test
    fun `decodes zstd compressed body`() {
        val original = """{"message":"ok","planet":"Tatooine"}"""
        val compressed = Zstd.compress(original.toByteArray(Charsets.UTF_8))
        val headers = HttpHeaders().apply { set(HttpHeaders.CONTENT_ENCODING, "zstd") }

        assertEquals(original, GatewayBodyUtils.decodeBody(compressed, headers, Charsets.UTF_8))
    }

    @Test
    fun `decodes deflate compressed body`() {
        val original = """{"status":"deflated"}"""
        val compressed = ByteArrayOutputStream().use { baos ->
            DeflaterOutputStream(baos).use { it.write(original.toByteArray(Charsets.UTF_8)) }
            baos.toByteArray()
        }
        val headers = HttpHeaders().apply { set(HttpHeaders.CONTENT_ENCODING, "deflate") }

        assertEquals(original, GatewayBodyUtils.decodeBody(compressed, headers, Charsets.UTF_8))
    }
}
