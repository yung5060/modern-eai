package com.eai.gateway.config

import jakarta.validation.Valid
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Positive
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.cloud.context.config.annotation.RefreshScope
import org.springframework.stereotype.Component
import org.springframework.validation.annotation.Validated
import java.net.URI
import java.nio.charset.Charset

/**
 * Externalized EAI gateway properties loaded from Spring Cloud Config Server (with local fallbacks).
 * Annotated with [RefreshScope] so route table, header, and REST settings update live via POST /actuator/refresh.
 * Uses a no-arg constructor with mutable properties (JavaBean binding) as required for @Component beans.
 */
@Component
@RefreshScope
@Validated
@ConfigurationProperties(prefix = "eai.gateway")
class EaiGatewayProperties {

    @field:NotBlank
    var rootPath: String = "/"

    @field:Valid
    var header: HeaderProperties = HeaderProperties()

    @field:Valid
    var rest: RestProperties = RestProperties()

    @field:Valid
    var kafka: KafkaProperties = KafkaProperties()

    var routes: Map<String, URI> = emptyMap()

    class HeaderProperties {
        @field:Min(0)
        var interfaceIdOffset: Int = 0

        @field:Positive
        var interfaceIdLength: Int = 10

        @field:Min(0)
        var uuidOffset: Int = 10

        @field:Positive
        var uuidLength: Int = 36

        @field:NotBlank
        var charset: String = "UTF-8"

        fun resolvedCharset(): Charset = Charset.forName(charset)
    }

    class RestProperties {
        @field:NotBlank
        var pathPrefix: String = "/REST"

        @field:NotBlank
        var interfaceIdHeader: String = "X-Interface-Id"

        @field:NotBlank
        var uuidHeader: String = "X-Uuid"
    }

    class KafkaProperties {
        var enabled: Boolean = true

        @field:NotBlank
        var topic: String = "gateway-logs"
    }
}
