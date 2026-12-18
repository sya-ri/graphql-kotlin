/*
 * Copyright 2022 Expedia, Inc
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

package com.expediagroup.graphql.server.execution

import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.generator.extensions.get
import com.expediagroup.graphql.generator.extensions.plus
import com.expediagroup.graphql.server.execution.IncrementalDelivery.Format
import com.expediagroup.graphql.server.types.GraphQLRequest
import com.expediagroup.graphql.server.types.GraphQLResponse
import com.expediagroup.graphql.server.types.GraphQLServerRequest
import com.expediagroup.graphql.server.types.GraphQLServerResponse
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.coroutineScope
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

/**
 * A basic server implementation that parses the incoming request and returns a [GraphQLResponse].
 * Subscriptions require more server-specific details and should be implemented separately.
 */
open class GraphQLServer<Request>(
    private val requestParser: GraphQLRequestParser<Request>,
    private val contextFactory: GraphQLContextFactory<Request>,
    private val requestHandler: GraphQLRequestHandler
) {
    /**
     * Select an HTTP response from the parsed Accept ranges. A batch requires a JSON response.
     * Return null when the parser cannot produce a request. The context is created here, but a
     * multipart operation runs on collection. Collect [IncrementalDelivery.Multipart.parts] only once.
     *
     * This entry point does not call [execute]. Apply authorization and auditing to both paths.
     */
    @ExperimentalDefer
    open suspend fun executeHttp(
        request: Request,
        acceptedTypes: List<Pair<String, Map<String, String>>>,
        supportsGraphQLJson: Boolean = false
    ): IncrementalDelivery? = coroutineScope {
        val operation = requestParser.parseRequest(request) ?: return@coroutineScope null
        val format = IncrementalDelivery.negotiate(acceptedTypes, supportsGraphQLJson, supportsMultipart = operation is GraphQLRequest)
        when (format) {
            Format.NOT_ACCEPTABLE -> IncrementalDelivery.NotAcceptable
            Format.MULTIPART -> {
                val results = requestHandler.executeIncrementally(operation as GraphQLRequest, contextFactory.generateContext(request))
                IncrementalDelivery.Multipart(results)
            }
            Format.JSON, Format.GRAPHQL_JSON ->
                IncrementalDelivery.Json(executeParsed(request, operation), useGraphQLResponseMediaType = format == Format.GRAPHQL_JSON)
        }
    }

    /**
     * Default execution logic for handling a [Request] and returning a [GraphQLServerResponse].
     *
     * If null is returned, that indicates a problem parsing the request or context.
     * If the request is valid, a [GraphQLServerResponse] should always be returned.
     * In the case of errors or exceptions, return a response with GraphQLErrors populated.
     * If you need custom logic inside this method you can override this class or choose not to use it.
     */
    open suspend fun execute(
        request: Request
    ): GraphQLServerResponse? = coroutineScope {
        requestParser.parseRequest(request)?.let { executeParsed(request, it) }
    }

    private suspend fun CoroutineScope.executeParsed(request: Request, graphQLRequest: GraphQLServerRequest): GraphQLServerResponse {
        val graphQLContext = contextFactory.generateContext(request)

        val customCoroutineContext = (graphQLContext.get<CoroutineContext>() ?: EmptyCoroutineContext)
        val graphQLExecutionScope = CoroutineScope(
            coroutineContext + customCoroutineContext + SupervisorJob()
        )

        val graphQLContextWithCoroutineScope = graphQLContext + mapOf(
            CoroutineScope::class to graphQLExecutionScope
        )

        return requestHandler.executeRequest(graphQLRequest, graphQLContextWithCoroutineScope)
    }
}
