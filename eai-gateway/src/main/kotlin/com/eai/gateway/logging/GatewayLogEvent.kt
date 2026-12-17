package com.eai.gateway.logging

/**
 * Plain JSON Kafka log payload (no Schema Registry).
 * Serializes with keys: `uuid`, `type` ("req" or "res"), and `body`.
 */
data class GatewayLogEvent(
    val uuid: String,
    val type: String,
    val body: String,
) {
    companion object {
        const val TYPE_REQUEST = "req"
        const val TYPE_RESPONSE = "res"
    }
}
