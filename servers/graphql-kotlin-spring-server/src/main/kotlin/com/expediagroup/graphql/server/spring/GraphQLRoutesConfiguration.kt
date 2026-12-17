/*
 * Copyright 2023 Expedia, Inc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.expediagroup.graphql.server.spring

import org.springframework.beans.factory.annotation.Value
import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.server.execution.IncrementalDelivery
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.web.reactive.function.server.ServerResponse
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.reactor.asFlux
import kotlinx.coroutines.reactor.awaitSingle
import reactor.core.publisher.Mono
import org.springframework.core.ResolvableType
import org.springframework.core.io.buffer.DataBufferUtils
import org.springframework.http.codec.EncoderHttpMessageWriter
import org.springframework.core.codec.Encoder
import com.expediagroup.graphql.server.spring.execution.SpringGraphQLServer
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Import
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.ServerRequest
import org.springframework.web.reactive.function.server.bodyValueAndAwait
import org.springframework.web.reactive.function.server.buildAndAwait
import org.springframework.web.reactive.function.server.coRouter

/**
 * Default route configuration for GraphQL endpoints.
 * Can handle requests over GET or POST as per the following guidelines:
 * https://graphql.org/learn/serving-over-http/
 */
@Configuration
@Import(GraphQLSchemaConfiguration::class)
class GraphQLRoutesConfiguration(
    private val config: GraphQLConfigurationProperties,
    private val graphQLServer: SpringGraphQLServer
) {

    @Value("\${graphql.defer.enabled:false}")
    private var deferEnabled = false

    @OptIn(ExperimentalDefer::class)
    @Bean
    fun graphQLRoutes() = coRouter {
        require(!deferEnabled || (!config.batching.enabled && !config.federation.enabled)) {
            "Experimental @defer requires a non-federated schema and automatic DataLoader dispatch"
        }
        val isEndpointRequest = POST(config.endpoint) or GET(config.endpoint)
        val isNotWebSocketRequest = headers { isWebSocketHeaders(it) }.not()

        (isEndpointRequest and isNotWebSocketRequest).invoke route@{ serverRequest ->
            try {
                val accepted = serverRequest.headers().accept()
                val acceptMediaType = if (deferEnabled) {
                    val ranges = accepted.map { media ->
                        "${media.type}/${media.subtype}" to media.parameters.mapValues { it.value.removeSurrounding("\"") }
                    }
                    when (IncrementalDelivery.negotiate(ranges, supportsGraphQLJson = true)) {
                        IncrementalDelivery.MULTIPART -> return@route multipart(serverRequest)
                        IncrementalDelivery.NOT_ACCEPTABLE -> return@route status(HttpStatus.NOT_ACCEPTABLE).buildAndAwait()
                        IncrementalDelivery.GRAPHQL_JSON -> MediaType.APPLICATION_GRAPHQL_RESPONSE
                        IncrementalDelivery.JSON -> MediaType.APPLICATION_JSON
                    }
                } else {
                    accepted.find { it != MediaType.ALL && it.includes(MediaType.APPLICATION_GRAPHQL_RESPONSE) }
                        ?.let { MediaType.APPLICATION_GRAPHQL_RESPONSE }
                        ?: MediaType.APPLICATION_JSON
                }
                val graphQLResponse = graphQLServer.execute(serverRequest)
                if (graphQLResponse != null) {
                    ok().apply { if (deferEnabled) varyBy(HttpHeaders.ACCEPT) }.contentType(acceptMediaType).bodyValueAndAwait(graphQLResponse)
                } else {
                    badRequest().buildAndAwait()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                badRequest().buildAndAwait()
            }
        }
    }

    @OptIn(ExperimentalDefer::class)
    private suspend fun multipart(request: ServerRequest): ServerResponse {
        val results = graphQLServer.executeIncrementally(request) ?: return ServerResponse.badRequest().buildAndAwait()
        return ServerResponse.ok()
            .varyBy(HttpHeaders.ACCEPT)
            .contentType(MediaType.parseMediaType(IncrementalDelivery.CONTENT_TYPE))
            .body { response, context ->
                val type = ResolvableType.forClass(Map::class.java)
                val writer = context.messageWriters().filterIsInstance<EncoderHttpMessageWriter<*>>()
                    .first { it.canWrite(type, MediaType.APPLICATION_JSON) }
                @Suppress("UNCHECKED_CAST")
                val encoder = writer.encoder as Encoder<Any>
                val factory = response.bufferFactory()
                val parts = IncrementalDelivery.multipart(results) { result ->
                    val buffer = encoder.encodeValue(result, factory, type, MediaType.APPLICATION_JSON, emptyMap())
                    try {
                        buffer.toString(Charsets.UTF_8)
                    } finally {
                        DataBufferUtils.release(buffer)
                    }
                }
                val buffers = parts.asFlux().map { part ->
                    Mono.fromSupplier { factory.wrap(part.toByteArray()) }
                }
                response.writeAndFlushWith(buffers)
            }.awaitSingle()
    }

    /**
     * These headers are defined in the HTTP Protocol upgrade mechanism that identify a web socket request
     * https://developer.mozilla.org/en-US/docs/Web/HTTP/Protocol_upgrade_mechanism
     */
    private fun isWebSocketHeaders(headers: ServerRequest.Headers): Boolean {
        val isUpgrade = requestContainsHeader(headers, "Connection", "Upgrade")
        val isWebSocket = requestContainsHeader(headers, "Upgrade", "websocket")
        return isUpgrade and isWebSocket
    }

    private fun requestContainsHeader(headers: ServerRequest.Headers, headerName: String, headerValue: String): Boolean =
        headers.header(headerName).map { it.lowercase() }.contains(headerValue.lowercase())
}
