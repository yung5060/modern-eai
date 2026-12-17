package com.eai.gateway.routing

import com.eai.gateway.config.EaiGatewayProperties
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.web.server.ResponseStatusException
import java.nio.charset.Charset
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class FixedLengthInterfaceIdExtractorTest {

    private fun propertiesWith(offset: Int, length: Int, charset: String) = EaiGatewayProperties().apply {
        header.interfaceIdOffset = offset
        header.interfaceIdLength = length
        header.charset = charset
    }

    @Test
    fun `extracts trimmed interfaceId using byte offset with MS949 Korean prefix`() {
        // "한글" is 4 bytes in MS949 (2 bytes per Korean character), followed by 10-byte interfaceId
        val extractor = FixedLengthInterfaceIdExtractor(propertiesWith(offset = 4, length = 10, charset = "MS949"))
        val ms949 = Charset.forName("MS949")
        val payload = "한글IF_ACC01  홍길동".toByteArray(ms949)

        assertEquals("IF_ACC01", extractor.extract(payload))
    }

    @Test
    fun `extracts interfaceId at byte offset zero with UTF-8`() {
        val extractor = FixedLengthInterfaceIdExtractor(propertiesWith(offset = 0, length = 8, charset = "UTF-8"))
        val payload = "EAI_0001PAYLOAD_DATA".toByteArray(Charsets.UTF_8)

        assertEquals("EAI_0001", extractor.extract(payload))
    }

    @Test
    fun `throws 400 when body is shorter than offset plus length`() {
        val extractor = FixedLengthInterfaceIdExtractor(propertiesWith(offset = 4, length = 10, charset = "UTF-8"))

        val ex = assertFailsWith<ResponseStatusException> {
            extractor.extract("SHORT".toByteArray(Charsets.UTF_8))
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
    }

    @Test
    fun `throws 400 when extracted interfaceId slice is blank`() {
        val extractor = FixedLengthInterfaceIdExtractor(propertiesWith(offset = 0, length = 10, charset = "UTF-8"))

        val ex = assertFailsWith<ResponseStatusException> {
            extractor.extract("          BODY".toByteArray(Charsets.UTF_8))
        }
        assertEquals(HttpStatus.BAD_REQUEST, ex.statusCode)
    }
}
