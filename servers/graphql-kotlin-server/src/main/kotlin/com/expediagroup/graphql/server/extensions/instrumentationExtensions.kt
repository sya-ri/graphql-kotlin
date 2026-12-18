package com.expediagroup.graphql.server.extensions

import com.expediagroup.graphql.dataloader.instrumentation.syncexhaustion.GraphQLSyncExecutionExhaustedDataLoaderDispatcher
import graphql.execution.instrumentation.ChainedInstrumentation
import graphql.execution.instrumentation.Instrumentation
import graphql.execution.instrumentation.tracing.TracingInstrumentation

internal fun Instrumentation.isBatchDataLoaderInstrumentation(): Boolean =
    javaClass == GraphQLSyncExecutionExhaustedDataLoaderDispatcher::class.java

// GraphQL Java 26.1's tracing instrumentation rebuilds the result without its publisher.
internal fun Instrumentation.discardsIncrementalResults(): Boolean =
    this is TracingInstrumentation || (this is ChainedInstrumentation && instrumentations.any { it.discardsIncrementalResults() })
