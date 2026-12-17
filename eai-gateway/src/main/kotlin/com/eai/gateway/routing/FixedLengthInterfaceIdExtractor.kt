package com.eai.gateway.routing

import com.eai.gateway.config.EaiGatewayProperties
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Component
import org.springframework.web.server.ResponseStatusException

@Component
class FixedLengthInterfaceIdExtractor(
    private val properties: EaiGatewayProperties,
) {

    fun extract(bodyBytes: ByteArray): String {
        val offset = properties.header.interfaceIdOffset
        val length = properties.header.interfaceIdLength
        val requiredLength = offset + length

        if (bodyBytes.size < requiredLength) {
            throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Fixed-length body is too short (${bodyBytes.size} bytes); expected at least $requiredLength bytes to read interfaceId",
            )
        }

        val interfaceId = String(bodyBytes, offset, length, properties.header.resolvedCharset()).trim()
        if (interfaceId.isEmpty()) {
            throw ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Extracted interfaceId at byte range [$offset, $requiredLength) is blank",
            )
        }

        return interfaceId
    }
}
