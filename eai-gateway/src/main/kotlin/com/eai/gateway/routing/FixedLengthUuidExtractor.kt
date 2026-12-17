package com.eai.gateway.routing

import com.eai.gateway.config.EaiGatewayProperties
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Component
import org.springframework.web.server.ResponseStatusException

@Component
class FixedLengthUuidExtractor(
    private val properties: EaiGatewayProperties,
) {

    fun extract(bodyBytes: ByteArray): String {
        val offset = properties.header.uuidOffset
        val length = properties.header.uuidLength
        val requiredLength = offset + length

        if (bodyBytes.size < requiredLength) {
            throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Fixed-length body is too short (${bodyBytes.size} bytes); expected at least $requiredLength bytes to read uuid",
            )
        }

        val uuid = String(bodyBytes, offset, length, properties.header.resolvedCharset()).trim()
        if (uuid.isEmpty()) {
            throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Extracted uuid at byte range [$offset, $requiredLength) is blank",
            )
        }

        return uuid
    }
}
