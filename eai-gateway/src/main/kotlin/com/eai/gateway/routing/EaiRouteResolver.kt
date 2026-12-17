package com.eai.gateway.routing

import com.eai.gateway.config.EaiGatewayProperties
import org.springframework.stereotype.Component
import java.net.URI

interface EaiRouteResolver {
    suspend fun resolve(interfaceId: String): URI?
}

@Component
class PropertiesEaiRouteResolver(
    private val properties: EaiGatewayProperties,
) : EaiRouteResolver {

    override suspend fun resolve(interfaceId: String): URI? = properties.routes[interfaceId]
}
