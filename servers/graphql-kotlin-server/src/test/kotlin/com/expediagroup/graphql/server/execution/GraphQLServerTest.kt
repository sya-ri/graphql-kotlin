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
import com.expediagroup.graphql.generator.extensions.toGraphQLContext
import com.expediagroup.graphql.server.types.GraphQLBatchRequest
import com.expediagroup.graphql.server.types.GraphQLRequest
import graphql.GraphQLContext
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertSame

@ExperimentalCoroutinesApi
class GraphQLServerTest {

    class MockHttpRequest

    @OptIn(ExperimentalDefer::class)
    @Test
    fun `a multipart-only request rejects a batch before executing it`() = runBlocking {
        val request = MockHttpRequest()
        val operation = GraphQLRequest("{ hello }")
        val context = GraphQLContext.getDefault()
        val parser = mockk<GraphQLRequestParser<MockHttpRequest>>()
        val factory = mockk<GraphQLContextFactory<MockHttpRequest>>()
        val handler = mockk<GraphQLRequestHandler>()
        val results = flowOf(mapOf("data" to emptyMap<String, String>()))
        coEvery { parser.parseRequest(request) } returnsMany listOf(null, GraphQLBatchRequest(operation), operation)
        coEvery { factory.generateContext(request) } returns context
        every { handler.executeIncrementally(operation, context) } returns results
        val server = GraphQLServer(parser, factory, handler)
        val accept = listOf("multipart/mixed" to mapOf("deferSpec" to "20220824"))
        assertNull(server.executeHttp(request, accept))
        assertSame(IncrementalDelivery.NotAcceptable, server.executeHttp(request, accept))
        assertIs<IncrementalDelivery.Multipart>(server.executeHttp(request, accept))
        coVerify(exactly = 3) { parser.parseRequest(request) }
        coVerify(exactly = 1) { factory.generateContext(request) }
    }

    @Test
    fun `the request handler and parser are called`() {
        val mockParser = mockk<GraphQLRequestParser<MockHttpRequest>> {
            coEvery { parseRequest(any()) } returns GraphQLBatchRequest(
                requests = listOf(
                    mockk {
                        every { query } returns "query OperationName { parent { child } }"
                    }
                )
            )
        }
        val mockContextFactory = mockk<GraphQLContextFactory<MockHttpRequest>> {
            coEvery { generateContext(any()) } returns mapOf("foo" to 1).toGraphQLContext()
        }
        val mockHandler = mockk<GraphQLRequestHandler> {
            coEvery { executeRequest(any(), any()) } returns mockk()
        }

        val server = GraphQLServer(mockParser, mockContextFactory, mockHandler)

        runBlocking { server.execute(mockk()) }

        coVerify(exactly = 1) {
            mockParser.parseRequest(any())
            mockContextFactory.generateContext(any())
            mockHandler.executeRequest(any(), any())
        }
    }

    @Test
    fun `the request handler and parser are called for a batch with a mutation`() {
        val mockParser = mockk<GraphQLRequestParser<MockHttpRequest>> {
            coEvery { parseRequest(any()) } returns GraphQLBatchRequest(
                requests = listOf(
                    mockk {
                        every { query } returns "query OperationName { parent { child } }"
                    },
                    mockk {
                        every { query } returns "mutation OperationName { field { to { mutate } } }"
                    }
                )
            )
        }
        val mockContextFactory = mockk<GraphQLContextFactory<MockHttpRequest>> {
            coEvery { generateContext(any()) } returns mapOf("foo" to 1).toGraphQLContext()
        }
        val mockHandler = mockk<GraphQLRequestHandler> {
            coEvery { executeRequest(any(), any()) } returns mockk()
        }

        val server = GraphQLServer(mockParser, mockContextFactory, mockHandler)

        runBlocking { server.execute(mockk()) }

        coVerify(exactly = 1) {
            mockParser.parseRequest(any())
            mockContextFactory.generateContext(any())
        }
        coVerify(exactly = 1) {
            mockHandler.executeRequest(any(), any())
        }
    }

    @Test
    fun `null context is used and passed to the request handler`() {
        val mockParser = mockk<GraphQLRequestParser<MockHttpRequest>> {
            coEvery { parseRequest(any()) } returns mockk<GraphQLRequest> {
                every { query } returns "query OperationName { parent { child } }"
            }
        }
        val mockContextFactory = mockk<GraphQLContextFactory<MockHttpRequest>> {
            coEvery { generateContext(any()) } returns mapOf(1 to "foo").toGraphQLContext()
        }
        val mockHandler = mockk<GraphQLRequestHandler> {
            coEvery { executeRequest(any(), any()) } returns mockk()
        }

        val server = GraphQLServer(mockParser, mockContextFactory, mockHandler)

        runBlocking { server.execute(mockk()) }

        coVerify(exactly = 1) {
            mockParser.parseRequest(any())
            mockContextFactory.generateContext(any())
            mockHandler.executeRequest(any(), any())
        }
    }

    @Test
    fun `null graphQL context is used and passed to the request handler`() {
        val mockParser = mockk<GraphQLRequestParser<MockHttpRequest>> {
            coEvery { parseRequest(any()) } returns mockk<GraphQLRequest>()
        }
        val mockContextFactory = mockk<GraphQLContextFactory<MockHttpRequest>> {
            coEvery { generateContext(any()) } returns emptyMap<Any, Any>().toGraphQLContext()
        }
        val mockHandler = mockk<GraphQLRequestHandler> {
            coEvery { executeRequest(any(), any()) } returns mockk()
        }

        val server = GraphQLServer(mockParser, mockContextFactory, mockHandler)

        runBlocking { server.execute(mockk()) }

        coVerify(exactly = 1) {
            mockParser.parseRequest(any())
            mockContextFactory.generateContext(any())
            mockHandler.executeRequest(any(), any())
        }
    }

    @Test
    fun `returns null if the request handler returns null`() {
        val mockParser = mockk<GraphQLRequestParser<MockHttpRequest>> {
            coEvery { parseRequest(any()) } returns null
        }
        val mockContextFactory = mockk<GraphQLContextFactory<MockHttpRequest>> {
            coEvery { generateContext(any()) } returns emptyMap<Any, Any>().toGraphQLContext()
        }
        val mockHandler = mockk<GraphQLRequestHandler> {
            coEvery { executeRequest(any(), any()) } returns mockk()
        }

        val server = GraphQLServer(mockParser, mockContextFactory, mockHandler)

        runBlocking { server.execute(mockk()) }

        coVerify(exactly = 1) {
            mockParser.parseRequest(any())
        }
        coVerify(exactly = 0) {
            mockContextFactory.generateContext(any())
            mockHandler.executeRequest(any(), any())
        }
    }
}
