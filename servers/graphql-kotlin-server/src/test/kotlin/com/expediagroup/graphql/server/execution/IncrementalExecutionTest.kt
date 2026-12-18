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

import com.expediagroup.graphql.apq.cache.DefaultAutomaticPersistedQueriesCache
import com.expediagroup.graphql.apq.extensions.getQueryId
import com.expediagroup.graphql.apq.provider.AutomaticPersistedQueriesProvider
import com.expediagroup.graphql.dataloader.KotlinDataLoader
import com.expediagroup.graphql.dataloader.KotlinDataLoaderRegistryFactory
import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.generator.SchemaGeneratorConfig
import com.expediagroup.graphql.generator.TopLevelObject
import com.expediagroup.graphql.generator.toSchema
import com.expediagroup.graphql.server.extensions.getValueFromDataLoader
import com.expediagroup.graphql.server.types.GraphQLRequest
import com.expediagroup.graphql.server.types.GraphQLResponse
import graphql.ExecutionInput
import graphql.ExecutionResult
import graphql.GraphQL
import graphql.GraphQLContext
import graphql.execution.instrumentation.ChainedInstrumentation
import graphql.execution.instrumentation.InstrumentationState
import graphql.execution.instrumentation.SimplePerformantInstrumentation
import graphql.execution.instrumentation.parameters.InstrumentationExecutionParameters
import graphql.execution.instrumentation.tracing.TracingInstrumentation
import graphql.schema.DataFetchingEnvironment
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.dataloader.DataLoader
import org.dataloader.DataLoaderFactory
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.util.concurrent.CompletableFuture
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@OptIn(ExperimentalDefer::class)
@Timeout(15)
class IncrementalExecutionTest {
    private val query = TestQuery()
    private val schema = toSchema(
        SchemaGeneratorConfig(listOf(javaClass.packageName)).apply { deferEnabled = true },
        listOf(TopLevelObject(query))
    )
    private val batches = mutableListOf<List<Int>>()
    private val handler = GraphQLRequestHandler(
        GraphQL.newGraphQL(schema).build(),
        KotlinDataLoaderRegistryFactory(
            object : KotlinDataLoader<Int, Int> {
                override val dataLoaderName = "numbers"

                override fun getDataLoader(graphQLContext: GraphQLContext): DataLoader<Int, Int> =
                    DataLoaderFactory.newDataLoader { keys ->
                        batches.add(keys)
                        CompletableFuture.completedFuture(keys)
                    }
            }
        )
    )

    private fun execute(document: String, variables: Map<String, Any> = emptyMap()) = runBlocking {
        handler.executeIncrementally(GraphQLRequest(document, variables = variables), GraphQLContext.of(mapOf("key" to "value"))).toList()
    }

    private fun Map<String, Any?>.patch() = (getValue("incremental") as List<*>).single() as Map<*, *>

    @Test
    fun `instrumentation can attach extensions without losing deferred data`() {
        val instrumentation = object : SimplePerformantInstrumentation() {
            override fun instrumentExecutionResult(
                executionResult: ExecutionResult,
                parameters: InstrumentationExecutionParameters,
                state: InstrumentationState?
            ): CompletableFuture<ExecutionResult> = CompletableFuture.completedFuture(
                executionResult.transform { it.extensions(mapOf("trace" to "id")) }
            )
        }
        val engine = GraphQL.newGraphQL(schema).instrumentation(instrumentation).build()
        val results = runBlocking {
            GraphQLRequestHandler(engine).executeIncrementally(GraphQLRequest("{ ... @defer { items { id } } }")).toList()
        }
        assertEquals(mapOf("trace" to "id"), results.first()["extensions"])
        assertEquals(listOf(true, false), results.map { it["hasNext"] })
    }

    @Test
    fun `reject manually disabled DataLoader dispatch before running a resolver`() {
        val engine = GraphQL.newGraphQL(schema).doNotAutomaticallyDispatchDataLoader().build()
        assertFailsWith<IllegalArgumentException> {
            runBlocking { GraphQLRequestHandler(engine).executeIncrementally(GraphQLRequest("{ immediate }")).toList() }
        }
    }

    @Test
    fun `reject tracing that loses the incremental publisher`() {
        val graphQL = GraphQL.newGraphQL(schema).instrumentation(ChainedInstrumentation(ChainedInstrumentation(TracingInstrumentation()))).build()
        val result = runBlocking {
            GraphQLRequestHandler(graphQL).executeIncrementally(GraphQLRequest("{ ... @defer { items { id } } }")).toList().single()
        }
        assertTrue(result.containsKey("errors"))
    }

    @Test
    fun `a cached document can be executed with and without incremental delivery`() = runBlocking {
        val engine = GraphQL.newGraphQL(schema)
            .valueUnboxer { value -> if (value == 1) 10 else value }
            .preparsedDocumentProvider(AutomaticPersistedQueriesProvider(DefaultAutomaticPersistedQueriesCache()))
            .build()
        val handler = GraphQLRequestHandler(engine)
        val document = "{ ... @defer { items { id } } }"
        val hash = ExecutionInput.newExecutionInput(document).build().getQueryId()
        val persisted = GraphQLRequest(extensions = mapOf("persistedQuery" to mapOf("version" to 1, "sha256Hash" to hash)))
        assertTrue(handler.executeIncrementally(persisted).toList().single().containsKey("errors"))
        val regular = handler.executeRequest(persisted.copy(query = document)) as GraphQLResponse<*>
        assertNull(regular.errors)
        val parts = handler.executeIncrementally(persisted).toList()
        assertEquals(listOf(true, false), parts.map { it["hasNext"] })
        assertEquals(regular.data, parts.last().patch()["data"])
    }

    @Test
    fun `execution failures are errors but cancellation propagates`() {
        val graphQL = mockk<GraphQL> {
            every { instrumentation } returns ChainedInstrumentation()
            every { isDoNotAutomaticallyDispatchDataLoader } returns false
            every { transform(any()) } returns this@mockk
            every { executeAsync(any<ExecutionInput>()) } throws IllegalStateException("failed") andThenThrows CancellationException()
        }
        val results = GraphQLRequestHandler(graphQL).executeIncrementally(GraphQLRequest("{ immediate }"))
        val errors = runBlocking { results.toList().single()["errors"] } as List<*>
        assertEquals("failed", (errors.single() as Map<*, *>)["message"])
        assertFailsWith<CancellationException> { runBlocking { results.toList() } }
    }

    @Test
    fun `ordinary requests and disabled fragments have one complete result`() {
        val result = execute("{ immediate }").single()
        assertEquals(mapOf("data" to mapOf("immediate" to "value")), result)
        assertEquals(result, execute("{ ... @defer(if: false) { immediate } }").single())
        assertEquals(result, execute("query(\$later: Boolean!) { ... @defer(if: \$later) { immediate } }", mapOf("later" to false)).single())
    }

    @Test
    fun `independent deferred spreads share context and keep labels`() {
        val results = execute(
            """query(${'$'}later: Boolean!) {
                ...Fragment @defer(label: "first", if: ${'$'}later)
                ... @defer(label: "second", if: true) { alias: immediate }
            }
            fragment Fragment on Query { immediate }""",
            mapOf("later" to true)
        )
        assertEquals(emptyMap<String, Any>(), results.first()["data"])
        assertEquals(listOf(true, true, false), results.map { it["hasNext"] })
        val patches = results.drop(1).associate { it.patch()["label"] to it.patch()["data"] }
        assertEquals(mapOf("immediate" to "value"), patches["first"])
        assertEquals(mapOf("alias" to "value"), patches["second"])
    }

    @Test
    fun `nested fragments retain indexed paths`() {
        val results = execute("{ ... @defer { items { id ... @defer { name } } } }")
        assertEquals(4, results.size)
        val paths = results.drop(1).map { it.patch()["path"] }.toSet()
        assertEquals(setOf(emptyList(), listOf("items", 0), listOf("items", 1)), paths)
        assertEquals(false, results.last()["hasNext"])
    }

    @Test
    fun `validation and non-null errors retain their positions`() {
        assertTrue(execute("{ immediate @defer }").single().containsKey("errors"))
        val patch = execute("{ immediate ... @defer { failure } }").last().patch()
        assertTrue(patch.containsKey("data") && patch["data"] == null)
        val error = (patch["errors"] as List<*>).single() as Map<*, *>
        assertEquals(listOf("failure"), error["path"])
    }

    @Test
    fun `loader shares the cache with deferred fields and batches new keys`() {
        val results = execute("{ number(id: 1) ... @defer { cached: number(id: 1) b: number(id: 2) c: number(id: 3) } }")
        assertEquals(mapOf("cached" to 1, "b" to 2, "c" to 3), results.last().patch()["data"])
        assertEquals(listOf(listOf(1), listOf(2, 3)), batches)
    }

    @Test
    fun `cancel collection cancels a suspended deferred resolver`() = runBlocking {
        val job = launch { handler.executeIncrementally(GraphQLRequest("{ ... @defer { blocked } }")).toList() }
        query.started.await()
        assertFalse(query.cancelled.isCompleted)
        job.cancelAndJoin()
        assertTrue(query.cancelled.isCompleted)
    }

    class TestQuery {
        internal val started = CompletableDeferred<Unit>()
        internal val cancelled = CompletableDeferred<Unit>()

        fun immediate(environment: DataFetchingEnvironment): String = environment.graphQlContext.get<String>("key") ?: error("missing context")
        fun items() = listOf(Item(1, "a"), Item(2, "b"))
        fun failure(): String = error("failed")
        fun number(id: Int, environment: DataFetchingEnvironment): CompletableFuture<Int> = environment.getValueFromDataLoader("numbers", id)

        suspend fun blocked(): String = try {
            started.complete(Unit)
            awaitCancellation()
        } finally {
            cancelled.complete(Unit)
        }
    }

    data class Item(val id: Int, val name: String)
}
