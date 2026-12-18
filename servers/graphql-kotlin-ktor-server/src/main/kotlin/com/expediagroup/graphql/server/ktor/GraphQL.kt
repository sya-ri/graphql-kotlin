/*
 * Copyright 2024 Expedia, Inc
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

package com.expediagroup.graphql.server.ktor

import com.apollographql.federation.graphqljava.tracing.FederatedTracingInstrumentation
import com.expediagroup.graphql.apq.provider.AutomaticPersistedQueriesProvider
import com.expediagroup.graphql.dataloader.instrumentation.syncexhaustion.GraphQLSyncExecutionExhaustedDataLoaderDispatcher
import com.expediagroup.graphql.generator.ClasspathTypeResolver
import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.generator.SchemaGenerator
import com.expediagroup.graphql.generator.SchemaGeneratorConfig
import com.expediagroup.graphql.generator.SimpleTypeResolver
import com.expediagroup.graphql.generator.TopLevelObject
import com.expediagroup.graphql.generator.execution.FlowSubscriptionExecutionStrategy
import com.expediagroup.graphql.generator.federation.FederatedClasspathTypeResolver
import com.expediagroup.graphql.generator.federation.FederatedSchemaGeneratorConfig
import com.expediagroup.graphql.generator.federation.FederatedSchemaGeneratorHooks
import com.expediagroup.graphql.generator.federation.FederatedSimpleTypeResolver
import com.expediagroup.graphql.generator.federation.toFederatedSchema
import com.expediagroup.graphql.generator.internal.state.ClassScanner
import com.expediagroup.graphql.server.execution.GraphQLRequestHandler
import com.expediagroup.graphql.server.execution.IncrementalDelivery
import com.expediagroup.graphql.server.ktor.subscriptions.KtorGraphQLWebSocketServer
import graphql.execution.AsyncExecutionStrategy
import graphql.execution.AsyncSerialExecutionStrategy
import graphql.execution.instrumentation.ChainedInstrumentation
import graphql.execution.instrumentation.Instrumentation
import graphql.execution.preparsed.PreparsedDocumentProvider
import graphql.schema.GraphQLSchema
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.parseHeaderValue
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.BaseApplicationPlugin
import io.ktor.server.http.content.suppressCompression
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.server.response.respondBytesWriter
import io.ktor.util.AttributeKey
import io.ktor.utils.io.writeStringUtf8
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.jacksonMapperBuilder
import kotlin.reflect.KClass
import graphql.GraphQL as GraphQLEngine

/**
 * Ktor plugin that creates GraphQL server based on the provided [GraphQLConfiguration].
 *
 * A configuration of the `GraphQL` plugin might look as follows:
 * 1. Configure and install plugin
 *   ```kotlin
 *   install(GraphQL) {
 *      // your schema, engine and server configuration goes here
 *   }
 *   ```
 *
 * 2. Configure GraphQL routes
 *   ```kotlin
 *   routing {
 *      graphQLPostRoute()
 *   }
 *   ```
 *
 * @param config GraphQL configuration
 */
@OptIn(ExperimentalDefer::class)
class GraphQL(config: GraphQLConfiguration) {

    internal val deferEnabled = config.server.deferEnabled

    init {
        require(!deferEnabled || (!config.engine.batching.enabled && !config.schema.federation.enabled)) {
            "Experimental @defer requires a non-federated schema and automatic DataLoader dispatch"
        }
    }

    internal val incrementalJacksonConfiguration = config.server.jacksonConfiguration

    private val supportedPackages: List<String> = config.schema.packages ?: throw IllegalStateException("Missing required configuration - packages property is required")
    private val typeHierarchy: Map<KClass<*>, List<KClass<*>>>? = config.schema.typeHierarchy
    val schema: GraphQLSchema = if (config.schema.federation.enabled) {
        val schemaConfig = FederatedSchemaGeneratorConfig(
            supportedPackages = supportedPackages,
            topLevelNames = config.schema.topLevelNames,
            hooks = config.schema.hooks as? FederatedSchemaGeneratorHooks ?: throw IllegalStateException("Non federated schema generator hooks were specified when generating federated schema"),
            dataFetcherFactoryProvider = config.engine.dataFetcherFactoryProvider,
            introspectionEnabled = config.engine.introspection.enabled,
            typeResolver = if (typeHierarchy != null) {
                val entities = config.schema.federation.entities ?: emptyList()
                FederatedSimpleTypeResolver(typeHierarchy, entities)
            } else {
                FederatedClasspathTypeResolver(ClassScanner(supportedPackages))
            }
        )
        toFederatedSchema(
            config = schemaConfig,
            queries = config.schema.queries.toTopLevelObjects(),
            mutations = config.schema.mutations.toTopLevelObjects(),
            subscriptions = config.schema.subscriptions.toTopLevelObjects(),
            schemaObject = config.schema.schemaObject?.let { TopLevelObject(it) }
        )
    } else {
        val schemaConfig = SchemaGeneratorConfig(
            supportedPackages = supportedPackages,
            topLevelNames = config.schema.topLevelNames,
            hooks = config.schema.hooks,
            dataFetcherFactoryProvider = config.engine.dataFetcherFactoryProvider,
            introspectionEnabled = config.engine.introspection.enabled,
            typeResolver = typeHierarchy?.let { SimpleTypeResolver(it) } ?: ClasspathTypeResolver(ClassScanner(supportedPackages))
        )
        schemaConfig.deferEnabled = deferEnabled
        val generator = SchemaGenerator(schemaConfig)
        generator.use { gen ->
            gen.generateSchema(
                queries = config.schema.queries.toTopLevelObjects(),
                mutations = config.schema.mutations.toTopLevelObjects(),
                subscriptions = config.schema.subscriptions.toTopLevelObjects(),
                schemaObject = config.schema.schemaObject?.let { TopLevelObject(it) }
            )
        }
    }

    val engine: GraphQLEngine = GraphQLEngine.newGraphQL(schema)
        .queryExecutionStrategy(AsyncExecutionStrategy(config.engine.exceptionHandler))
        .mutationExecutionStrategy(AsyncSerialExecutionStrategy(config.engine.exceptionHandler))
        .subscriptionExecutionStrategy(FlowSubscriptionExecutionStrategy(config.engine.exceptionHandler))
        .valueUnboxer(config.engine.idValueUnboxer)
        .also { builder ->
            config.engine.executionIdProvider?.let { builder.executionIdProvider(it) }

            var preparsedDocumentProvider: PreparsedDocumentProvider? = config.engine.preparsedDocumentProvider
            if (config.engine.automaticPersistedQueries.enabled) {
                if (preparsedDocumentProvider != null) {
                    throw IllegalStateException("Custom prepared document provider and APQ specified - disable APQ or don't specify the provider")
                } else {
                    preparsedDocumentProvider = AutomaticPersistedQueriesProvider(config.engine.automaticPersistedQueries.cache)
                }
            }
            preparsedDocumentProvider?.let { builder.preparsedDocumentProvider(it) }

            val instrumentations = mutableListOf<Instrumentation>()
            if (config.engine.batching.enabled) {
                builder.doNotAutomaticallyDispatchDataLoader()
                instrumentations.add(
                    when (config.engine.batching.strategy) {
                        GraphQLConfiguration.BatchingStrategy.SYNC_EXHAUSTION -> GraphQLSyncExecutionExhaustedDataLoaderDispatcher()
                    }
                )
            }
            if (config.schema.federation.enabled && config.schema.federation.tracing.enabled) {
                instrumentations.add(FederatedTracingInstrumentation(FederatedTracingInstrumentation.Options(config.schema.federation.tracing.debug)))
            }

            instrumentations.addAll(config.engine.instrumentations)
            builder.instrumentation(ChainedInstrumentation(instrumentations))
        }
        .build()

    // TODO cannot override the request handler/server as it requires access to graphql engine
    private val requestHandler: GraphQLRequestHandler = GraphQLRequestHandler(
        graphQL = engine,
        dataLoaderRegistryFactory = config.engine.dataLoaderRegistryFactory
    )

    val server: KtorGraphQLServer = KtorGraphQLServer(
        requestParser = config.server.requestParser,
        contextFactory = config.server.contextFactory,
        requestHandler = requestHandler
    )

    val subscriptionServer: KtorGraphQLWebSocketServer by lazy {
        KtorGraphQLWebSocketServer(
            requestParser = config.server.subscriptions.requestParser,
            contextFactory = config.server.subscriptions.contextFactory,
            subscriptionHooks = config.server.subscriptions.hooks,
            requestHandler = requestHandler,
            initTimeoutMillis = config.server.subscriptions.connectionInitTimeout,
            objectMapper = jacksonMapperBuilder().apply(config.server.jacksonConfiguration).build(),
            subscriptionConcurrency = config.server.subscriptions.subscriptionConcurrency
        )
    }

    companion object Plugin : BaseApplicationPlugin<Application, GraphQLConfiguration, GraphQL> {
        override val key: AttributeKey<GraphQL> = AttributeKey("GraphQL")

        override fun install(pipeline: Application, configure: GraphQLConfiguration.() -> Unit): GraphQL {
            val config = GraphQLConfiguration(pipeline.environment.config).apply(configure)
            return GraphQL(config)
        }
    }
}

internal fun List<Any>.toTopLevelObjects(): List<TopLevelObject> = this.map {
    TopLevelObject(it)
}

@OptIn(ExperimentalDefer::class)
internal suspend fun GraphQL.executeRequest(call: ApplicationCall, mapper: Lazy<JsonMapper>) {
    if (deferEnabled) {
        call.response.header(HttpHeaders.Vary, HttpHeaders.Accept)
        val ranges = call.request.headers.getAll(HttpHeaders.Accept).orEmpty()
            .flatMap { parseHeaderValue(it) }
            .map { range -> range.value to range.params.associate { it.name to it.value } }
        when (val delivery = server.executeHttp(call.request, ranges)) {
            null -> call.respond(HttpStatusCode.BadRequest)
            IncrementalDelivery.NotAcceptable -> call.respond(HttpStatusCode.NotAcceptable)
            is IncrementalDelivery.Json -> call.respond(delivery.response)
            is IncrementalDelivery.Multipart -> {
                // Ktor's compression plugin can buffer the initial part until all resolvers finish.
                call.suppressCompression()
                call.respondBytesWriter(ContentType.parse(IncrementalDelivery.CONTENT_TYPE)) {
                    delivery.parts(mapper.value::writeValueAsString).collect { part ->
                        writeStringUtf8(part)
                        flush()
                    }
                }
            }
        }
    } else {
        server.executeRequest(call)
    }
}

internal suspend inline fun KtorGraphQLServer.executeRequest(call: ApplicationCall) =
    execute(call.request)?.let {
        call.respond(it)
    } ?: call.respond(HttpStatusCode.BadRequest)
