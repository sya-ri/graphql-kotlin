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

import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.server.execution.IncrementalDelivery.Format
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

@OptIn(ExperimentalDefer::class)
class IncrementalDeliveryTest {
    private val multipart = "multipart/mixed" to mapOf("deferSpec" to "20220824")
    private val json = "application/json" to emptyMap<String, String>()

    @Test
    fun `explicit JSON preferences take precedence over wildcards`() {
        val wildcard = "*/*" to emptyMap<String, String>()
        val rejected = mapOf("q" to "0")
        val graphql = "application/graphql-response+json"
        val ranges = listOf(wildcard, json.first to rejected, graphql to rejected)
        assertEquals(Format.NOT_ACCEPTABLE, IncrementalDelivery.negotiate(ranges, true))
        assertEquals(Format.JSON, IncrementalDelivery.negotiate(listOf(graphql to rejected, json), true))
        assertEquals(Format.GRAPHQL_JSON, IncrementalDelivery.negotiate(listOf(graphql to emptyMap(), json), true))
        assertEquals(Format.JSON, IncrementalDelivery.negotiate(listOf(json, multipart.first to multipart.second.plus("q" to "0.5"))))
        for (invalid in listOf("1.1", "1e0", "0.0001")) {
            assertEquals(Format.NOT_ACCEPTABLE, IncrementalDelivery.negotiate(listOf(json.first to mapOf("q" to invalid))))
        }
    }

    @Test
    fun `send exactly one opening and closing delimiter`() = runBlocking {
        val results = flowOf(mapOf("hasNext" to true), mapOf("hasNext" to false))
        val parts = IncrementalDelivery.Multipart(results).parts { "{}" }.toList()
        val header = "Content-Type: application/json; charset=utf-8\r\n\r\n"
        assertEquals(listOf("\r\n--graphql\r\n$header{}\r\n--graphql\r\n", "$header{}\r\n--graphql--\r\n"), parts)
    }

    @Test
    fun `require explicit supported version and respect quality`() {
        assertEquals(Format.JSON, IncrementalDelivery.negotiate(emptyList()))
        assertEquals(Format.MULTIPART, IncrementalDelivery.negotiate(listOf(json, multipart)))
        val disabled = multipart.first to multipart.second.plus("q" to "0")
        assertEquals(Format.JSON, IncrementalDelivery.negotiate(listOf(disabled, json)))
        val otherBoundary = multipart.first to multipart.second.plus("boundary" to "other")
        assertEquals(Format.NOT_ACCEPTABLE, IncrementalDelivery.negotiate(listOf(disabled, otherBoundary)))
        for (parameters in listOf(disabled.second, mapOf("incrementalSpec" to "v0.2"), mapOf("q" to "invalid"), emptyMap())) {
            assertEquals(Format.NOT_ACCEPTABLE, IncrementalDelivery.negotiate(listOf(multipart.first to parameters)))
        }
    }

    @Test
    fun `a publisher failure does not send a closing delimiter`() {
        val results = flow {
            emit(mapOf("hasNext" to true))
            error("stream failed")
        }
        val parts = mutableListOf<String>()
        assertFailsWith<IllegalStateException> {
            runBlocking { IncrementalDelivery.Multipart(results).parts { "{}" }.collect { parts.add(it) } }
        }
        assertEquals("\r\n--graphql\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{}\r\n--graphql\r\n", parts.single())
    }
}
