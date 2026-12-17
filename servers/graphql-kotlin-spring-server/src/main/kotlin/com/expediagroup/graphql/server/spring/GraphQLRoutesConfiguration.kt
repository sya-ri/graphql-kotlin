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

import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.server.execution.IncrementalDelivery
import com.expediagroup.graphql.server.spring.execution.SpringGraphQLServer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.reactor.asFlux
import kotlinx.coroutines.reactor.awaitSingle
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Import
import org.springframework.core.ResolvableType
import org.springframework.core.codec.Encoder
import org.springframework.core.io.buffer.DataBuffer
import org.springframework.core.io.buffer.DataBufferUtils
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.codec.EncoderHttpMessageWriter
import org.springframework.web.reactive.function.server.ServerRequest
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.reactive.function.server.bodyValueAndAwait
import org.springframework.web.reactive.function.server.buildAndAwait
import org.springframework.web.reactive.function.server.coRouter
import reactor.core.publisher.Mono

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

    @OptIn(ExperimentalDefer::class)
    @Bean
    fun graphQLRoutes() = coRouter {
        require(!config.deferEnabled || (!config.batching.enabled && !config.federation.enabled)) {
            "Experimental @defer requires a non-federated schema and automatic DataLoader dispatch"
        }
        // Overrides and proxies may enforce request policies only on the standard execution path.
        require(!config.deferEnabled || (graphQLServer.javaClass == SpringGraphQLServer::class.java && graphQLServer.usesDefaultRequestHandler)) {
            "Experimental @defer requires the default SpringGraphQLServer and GraphQLRequestHandler"
        }
        val isEndpointRequest = POST(config.endpoint) or GET(config.endpoint)
        val isNotWebSocketRequest = headers { isWebSocketHeaders(it) }.not()

        (isEndpointRequest and isNotWebSocketRequest).invoke route@{ serverRequest ->
            try {
                val accepted = serverRequest.headers().accept()
                if (config.deferEnabled) {
                    val ranges = accepted.map { media ->
                        "${media.type}/${media.subtype}" to media.parameters.mapValues { it.value.removeSurrounding("\"") }
                    }
                    return@route when (val delivery = graphQLServer.executeHttp(serverRequest, ranges, supportsGraphQLJson = true)) {
                        null -> badRequest().buildAndAwait()
                        IncrementalDelivery.NotAcceptable -> status(HttpStatus.NOT_ACCEPTABLE).buildAndAwait()
                        is IncrementalDelivery.Multipart -> multipart(delivery)
                        is IncrementalDelivery.Json -> {
                            val type = if (delivery.useGraphQLResponseMediaType) {
                                MediaType.APPLICATION_GRAPHQL_RESPONSE
                            } else {
                                MediaType.APPLICATION_JSON
                            }
                            ok().varyBy(HttpHeaders.ACCEPT).contentType(type).bodyValueAndAwait(delivery.response)
                        }
                    }
                }
                val acceptMediaType = accepted.find { it != MediaType.ALL && it.includes(MediaType.APPLICATION_GRAPHQL_RESPONSE) }
                    ?.let { MediaType.APPLICATION_GRAPHQL_RESPONSE }
                    ?: MediaType.APPLICATION_JSON
                val graphQLResponse = graphQLServer.execute(serverRequest)
                if (graphQLResponse != null) {
                    ok().contentType(acceptMediaType).bodyValueAndAwait(graphQLResponse)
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
    private suspend fun multipart(delivery: IncrementalDelivery.Multipart): ServerResponse =
        ServerResponse.ok()
            .varyBy(HttpHeaders.ACCEPT)
            .contentType(MediaType.parseMediaType(IncrementalDelivery.CONTENT_TYPE))
            .body { response, context ->
                val type = ResolvableType.forClass(Map::class.java)
                val writer = context.messageWriters().filterIsInstance<EncoderHttpMessageWriter<*>>()
                    .first { it.canWrite(type, MediaType.APPLICATION_JSON) }
                @Suppress("UNCHECKED_CAST")
                val encoder = writer.encoder as Encoder<Any>
                val factory = response.bufferFactory()
                val parts = delivery.parts { result ->
                    val buffer = encoder.encodeValue(result, factory, type, MediaType.APPLICATION_JSON, emptyMap())
                    try {
                        buffer.toString(Charsets.UTF_8)
                    } finally {
                        DataBufferUtils.release(buffer)
                    }
                }
                val buffers = parts.asFlux().map { part ->
                    Mono.fromSupplier { factory.wrap(part.toByteArray()) }
                        .doOnDiscard(DataBuffer::class.java) { DataBufferUtils.release(it) }
                }
                response.writeAndFlushWith(buffers)
            }.awaitSingle()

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
