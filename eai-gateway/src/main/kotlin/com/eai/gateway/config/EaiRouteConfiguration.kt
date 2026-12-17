package com.eai.gateway.config

import com.eai.gateway.filter.EaiBodyRoutingGatewayFilter
import com.eai.gateway.filter.EaiKafkaLoggingGatewayFilter
import com.eai.gateway.filter.EaiRestHeaderRoutingGatewayFilter
import org.springframework.cloud.gateway.filter.NettyWriteResponseFilter
import org.springframework.cloud.gateway.filter.OrderedGatewayFilter
import org.springframework.cloud.gateway.filter.RouteToRequestUrlFilter
import org.springframework.cloud.gateway.route.RouteLocator
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder
import org.springframework.cloud.gateway.route.builder.filters
import org.springframework.cloud.gateway.route.builder.routes
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class EaiRouteConfiguration {

    @Bean
    fun eaiRouteLocator(
        builder: RouteLocatorBuilder,
        properties: EaiGatewayProperties,
        eaiKafkaLoggingGatewayFilter: EaiKafkaLoggingGatewayFilter,
        eaiBodyRoutingGatewayFilter: EaiBodyRoutingGatewayFilter,
        eaiRestHeaderRoutingGatewayFilter: EaiRestHeaderRoutingGatewayFilter,
    ): RouteLocator = builder.routes {
        val loggingFilter = OrderedGatewayFilter(
            eaiKafkaLoggingGatewayFilter,
            NettyWriteResponseFilter.WRITE_RESPONSE_FILTER_ORDER - 1,
        )

        // Legacy fixed-length body routing scoped strictly to the root path ("/")
        route(id = "eai-root-body-routing") {
            path(properties.rootPath)
            filters {
                filter(loggingFilter)
                // Execute right after RouteToRequestUrlFilter (order 10000) so our dynamic target URI
                // overrides the placeholder route URI before NettyRoutingFilter forwards the request,
                // while staying strictly scoped to this route (NOT a GlobalFilter).
                filter(
                    OrderedGatewayFilter(
                        eaiBodyRoutingGatewayFilter,
                        RouteToRequestUrlFilter.ROUTE_TO_URL_FILTER_ORDER + 1,
                    ),
                )
            }
            // Placeholder URI; EaiBodyRoutingGatewayFilter sets GATEWAY_REQUEST_URL_ATTR per request.
            uri("no://op")
        }

        // REST routing scoped strictly to "/REST" and "/REST/**" using HTTP header interface ID
        route(id = "eai-rest-header-routing") {
            val restPrefix = properties.rest.pathPrefix.trimEnd('/')
            path(restPrefix, "$restPrefix/**")
            filters {
                filter(loggingFilter)
                filter(
                    OrderedGatewayFilter(
                        eaiRestHeaderRoutingGatewayFilter,
                        RouteToRequestUrlFilter.ROUTE_TO_URL_FILTER_ORDER + 1,
                    ),
                )
            }
            // Placeholder URI; EaiRestHeaderRoutingGatewayFilter sets GATEWAY_REQUEST_URL_ATTR per request.
            uri("no://op")
        }
    }
}
