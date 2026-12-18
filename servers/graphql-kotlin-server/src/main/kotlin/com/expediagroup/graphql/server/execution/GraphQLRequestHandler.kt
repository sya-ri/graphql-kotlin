/*
 * Copyright 2026 Expedia, Inc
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

import com.expediagroup.graphql.dataloader.KotlinDataLoaderRegistryFactory
import com.expediagroup.graphql.dataloader.instrumentation.syncexhaustion.DataLoaderSyncExecutionExhaustedDataLoaderDispatcher
import com.expediagroup.graphql.dataloader.instrumentation.syncexhaustion.GraphQLSyncExecutionExhaustedDataLoaderDispatcher
import com.expediagroup.graphql.dataloader.instrumentation.syncexhaustion.state.SyncExecutionExhaustedState
import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.generator.extensions.get
import com.expediagroup.graphql.server.extensions.containsMutation
import com.expediagroup.graphql.server.extensions.discardsIncrementalResults
import com.expediagroup.graphql.server.extensions.isBatchDataLoaderInstrumentation
import com.expediagroup.graphql.server.extensions.toExecutionInput
import com.expediagroup.graphql.server.extensions.toGraphQLError
import com.expediagroup.graphql.server.extensions.toGraphQLKotlinType
import com.expediagroup.graphql.server.extensions.toGraphQLResponse
import com.expediagroup.graphql.server.types.GraphQLBatchRequest
import com.expediagroup.graphql.server.types.GraphQLBatchResponse
import com.expediagroup.graphql.server.types.GraphQLRequest
import com.expediagroup.graphql.server.types.GraphQLResponse
import com.expediagroup.graphql.server.types.GraphQLServerRequest
import com.expediagroup.graphql.server.types.GraphQLServerResponse
import graphql.ExecutionInput
import graphql.ExecutionResult
import graphql.ExperimentalApi
import graphql.GraphQL
import graphql.GraphQLContext
import graphql.execution.AbortExecutionException
import graphql.execution.ExecutionContext
import graphql.execution.ExecutionStrategy
import graphql.execution.ExecutionStrategyParameters
import graphql.execution.instrumentation.ChainedInstrumentation
import graphql.execution.instrumentation.Instrumentation
import graphql.incremental.IncrementalExecutionResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.future.await
import kotlinx.coroutines.reactive.asFlow
import kotlinx.coroutines.supervisorScope
import org.dataloader.DataLoaderRegistry
import org.dataloader.instrumentation.DataLoaderInstrumentation
import java.util.concurrent.CompletableFuture
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

open class GraphQLRequestHandler(
    private val graphQL: GraphQL,
    private val dataLoaderRegistryFactory: KotlinDataLoaderRegistryFactory? = null
) {

    private val batchDataLoaderInstrumentationType: Class<Instrumentation>? =
        graphQL.instrumentation.let { instrumentation ->
            when {
                instrumentation is ChainedInstrumentation -> {
                    instrumentation.instrumentations
                        .firstOrNull(Instrumentation::isBatchDataLoaderInstrumentation)
                        ?.javaClass
                }
                instrumentation.isBatchDataLoaderInstrumentation() -> instrumentation.javaClass
                else -> null
            }
        }

    // Let GraphQL Java select the operation, including for cached documents, before any subscription resolver runs.
    private val incrementalGraphQL by lazy {
        graphQL.transform { builder ->
            builder.valueUnboxer(graphQL.valueUnboxer)
                .subscriptionExecutionStrategy(RejectSubscriptionExecutionStrategy)
        }
    }

    /**
     * Execute a GraphQL request in a non-blocking fashion.
     * This should only be used for queries and mutations.
     * Subscriptions require more specific server logic and will need to be handled separately.
     */
    open suspend fun executeRequest(
        graphQLRequest: GraphQLServerRequest,
        graphQLContext: GraphQLContext = GraphQLContext.getDefault()
    ): GraphQLServerResponse {
        // Only the incremental transport can deliver results after the initial response.
        graphQLContext.put(ExperimentalApi.ENABLE_INCREMENTAL_SUPPORT, false)
        return when (graphQLRequest) {
            is GraphQLRequest -> {
                val (context, dataLoaderInstrumentation) = getBatchContext(graphQLContext, 1)
                val dataLoaderRegistry = dataLoaderRegistryFactory?.generate(context, dataLoaderInstrumentation)
                execute(graphQLRequest, context, dataLoaderRegistry)
            }

            is GraphQLBatchRequest -> {
                if (graphQLRequest.containsMutation()) {
                    val (context, dataLoaderInstrumentation) = getBatchContext(graphQLContext, 1)
                    val dataLoaderRegistry = dataLoaderRegistryFactory?.generate(context, dataLoaderInstrumentation)
                    executeSequentially(graphQLRequest, context, dataLoaderRegistry)
                } else {
                    val (context, dataLoaderInstrumentation) = getBatchContext(graphQLContext, graphQLRequest.requests.size)
                    val dataLoaderRegistry = dataLoaderRegistryFactory?.generate(context, dataLoaderInstrumentation)
                    executeConcurrently(graphQLRequest, context, dataLoaderRegistry)
                }
            }
        }
    }

    /**
     * Execute one operation per collection. The first item is the initial result, followed by
     * GraphQL Java's experimental incremental payloads in their wire representation.
     * This entry point does not call [executeRequest]. Apply any custom request policies to both paths.
     */
    @ExperimentalDefer
    open fun executeIncrementally(
        request: GraphQLRequest,
        graphQLContext: GraphQLContext = GraphQLContext.getDefault()
    ): Flow<Map<String, Any?>> = flow {
        require(!graphQL.isDoNotAutomaticallyDispatchDataLoader && batchDataLoaderInstrumentationType == null) {
            "Incremental execution requires automatic DataLoader dispatch"
        }
        if (graphQL.instrumentation.discardsIncrementalResults()) {
            emit(mapOf("errors" to listOf(mapOf("message" to "TracingInstrumentation discards incremental results"))))
            return@flow
        }
        val context = GraphQLContext.newContext().of(graphQLContext).build()
        var input: ExecutionInput? = null
        val job = SupervisorJob(currentCoroutineContext()[Job])
        try {
            val customContext = context.get<CoroutineContext>() ?: EmptyCoroutineContext
            context.put(CoroutineScope::class, CoroutineScope(currentCoroutineContext() + customContext + job))
            context.put(ExperimentalApi.ENABLE_INCREMENTAL_SUPPORT, true)
            val registry = dataLoaderRegistryFactory?.generate(context)
            input = request.toExecutionInput(context, registry)
            val result = try {
                incrementalGraphQL.executeAsync(input).await()
            } catch (exception: CancellationException) {
                throw exception
            } catch (exception: Exception) {
                emit(mapOf("errors" to listOf(exception.toGraphQLError().toSpecification())))
                return@flow
            }
            emit(result.toSpecification())
            if (result is IncrementalExecutionResult) {
                result.incrementalItemPublisher.asFlow().buffer(0).collect { partial ->
                    emit(partial.toSpecification())
                }
            }
        } catch (failure: Throwable) {
            input?.cancel()
            throw failure
        } finally {
            job.cancel()
        }
    }

    private suspend fun execute(
        graphQLRequest: GraphQLRequest,
        batchGraphQLContext: GraphQLContext,
        dataLoaderRegistry: DataLoaderRegistry?
    ): GraphQLResponse<*> =
        try {
            graphQL.executeAsync(
                graphQLRequest.toExecutionInput(batchGraphQLContext, dataLoaderRegistry)
            ).await().toGraphQLResponse()
        } catch (exception: Exception) {
            val error = exception.toGraphQLError()
            GraphQLResponse<Any?>(errors = listOf(error.toGraphQLKotlinType()))
        }

    private suspend fun executeSequentially(
        batchRequest: GraphQLBatchRequest,
        batchGraphQLContext: GraphQLContext,
        dataLoaderRegistry: DataLoaderRegistry?,
    ): GraphQLBatchResponse =
        GraphQLBatchResponse(
            batchRequest.requests.map { request ->
                execute(request, batchGraphQLContext, dataLoaderRegistry)
            }
        )

    private suspend fun executeConcurrently(
        batchRequest: GraphQLBatchRequest,
        batchGraphQLContext: GraphQLContext,
        dataLoaderRegistry: DataLoaderRegistry?,
    ): GraphQLBatchResponse {
        val responses = supervisorScope {
            batchRequest.requests.map { request ->
                async {
                    execute(request, batchGraphQLContext, dataLoaderRegistry)
                }
            }.awaitAll()
        }
        return GraphQLBatchResponse(responses)
    }

    private fun getBatchContext(
        graphQLContext: GraphQLContext,
        batchSize: Int,
    ): Pair<GraphQLContext, DataLoaderInstrumentation?> =
        when (batchDataLoaderInstrumentationType) {
            GraphQLSyncExecutionExhaustedDataLoaderDispatcher::class.java -> {
                val syncExecutionExhaustedState = SyncExecutionExhaustedState(batchSize) { checkNotNull(graphQLContext.get<DataLoaderRegistry>(DataLoaderRegistry::class)) }
                graphQLContext.put(SyncExecutionExhaustedState::class, syncExecutionExhaustedState)
                graphQLContext to DataLoaderSyncExecutionExhaustedDataLoaderDispatcher(syncExecutionExhaustedState)
            }
            else -> graphQLContext to null
        }

    /**
     * Execute a GraphQL subscription operation in a non-blocking fashion.
     */
    open fun executeSubscription(
        graphQLRequest: GraphQLRequest,
        graphQLContext: GraphQLContext,
    ): Flow<GraphQLResponse<*>> {
        val dataLoaderRegistry = dataLoaderRegistryFactory?.generate(graphQLContext)
        val input = graphQLRequest.toExecutionInput(graphQLContext, dataLoaderRegistry)
        val executionResult = graphQL.execute(input)

        val resultFlow: Flow<ExecutionResult> = executionResult
            .getData<Flow<ExecutionResult>>() ?: flowOf(executionResult)

        return resultFlow
            .map { result -> result.toGraphQLResponse() }
            .catch { throwable ->
                val error = throwable.toGraphQLError()
                emit(GraphQLResponse<Any?>(errors = listOf(error.toGraphQLKotlinType())))
            }
    }
}

private object RejectSubscriptionExecutionStrategy : ExecutionStrategy() {
    override fun execute(
        executionContext: ExecutionContext,
        parameters: ExecutionStrategyParameters
    ): CompletableFuture<ExecutionResult> =
        CompletableFuture.completedFuture(AbortExecutionException("Use WebSocket transport for subscriptions").toExecutionResult())
}
