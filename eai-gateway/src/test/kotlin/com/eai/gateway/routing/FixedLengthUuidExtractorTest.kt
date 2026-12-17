package com.eai.gateway.routing

import com.eai.gateway.config.EaiGatewayProperties
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.web.server.ResponseStatusException
import java.nio.charset.Charset
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class FixedLengthUuidExtractorTest {

    private fun propertiesWith(offset: Int, length: Int, charset: String) = EaiGatewayProperties().apply {
        header.uuidOffset = offset
        header.uuidLength = length
        header.charset = charset
    }

    @Test
    fun `extracts trimmed uuid using byte offset with MS949 Korean prefix`() {
        val expectedUuid = "550e8400-e29b-41d4-a716-446655440000"
        // "한글" is 4 bytes in MS949 + 10-byte interfaceId = 14-byte offset
        val extractor = FixedLengthUuidExtractor(propertiesWith(offset = 14, length = 36, charset = "MS949"))
        val ms949 = Charset.forName("MS949")
        val payload = "한글IF_ACC01  ${expectedUuid}홍길동".toByteArray(ms949)

        assertEquals(expectedUuid, extractor.extract(payload))
    }

    @Test
    fun `extracts trimmed uuid with trailing spaces in UTF-8`() {
        val extractor = FixedLengthUuidExtractor(propertiesWith(offset = 10, length = 16, charset = "UTF-8"))
        val payload = "EAI_0001  UUID-12345      PAYLOAD".toByteArray(Charsets.UTF_8)

        assertEquals("UUID-12345", extractor.extract(payload))
    }

    @Test
    fun `throws 400 when body is shorter than uuid offset plus length`() {
        val extractor = FixedLengthUuidExtractor(propertiesWith(offset = 14, length = 36, charset = "UTF-8"))

        val ex = assertFailsWith<ResponseStatusException> {
            extractor.extract("0032IF_ACCT_01SHORT".toByteArray(Charsets.UTF_8))
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
    }

    @Test
    fun `throws 400 when extracted uuid slice is blank`() {
        val extractor = FixedLengthUuidExtractor(propertiesWith(offset = 10, length = 10, charset = "UTF-8"))

        val ex = assertFailsWith<ResponseStatusException> {
            extractor.extract("IF_ACCT_01          BODY".toByteArray(Charsets.UTF_8))
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
    }
}
