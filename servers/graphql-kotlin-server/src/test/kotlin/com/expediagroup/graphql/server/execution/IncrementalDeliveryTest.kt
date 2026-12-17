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
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

@OptIn(ExperimentalDefer::class)
class IncrementalDeliveryTest {
    private val multipart = "multipart/mixed" to mapOf("deferSpec" to "20220824")
    private val json = "application/json" to emptyMap<String, String>()

    @Test
    fun `require explicit supported version and respect quality`() {
        assertEquals(IncrementalDelivery.JSON, IncrementalDelivery.negotiate(emptyList()))
        assertEquals(IncrementalDelivery.MULTIPART, IncrementalDelivery.negotiate(listOf(json, multipart)))
        val disabled = multipart.first to multipart.second.plus("q" to "0")
        assertEquals(IncrementalDelivery.JSON, IncrementalDelivery.negotiate(listOf(disabled, json)))
        for (parameters in listOf(disabled.second, mapOf("incrementalSpec" to "v0.2"), mapOf("q" to "invalid"), emptyMap())) {
            assertEquals(IncrementalDelivery.NOT_ACCEPTABLE, IncrementalDelivery.negotiate(listOf(multipart.first to parameters)))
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
            runBlocking { IncrementalDelivery.multipart(results) { "{}" }.collect { parts.add(it) } }
        }
        assertEquals("\r\n--graphql\r\nContent-Type: application/json; charset=utf-8\r\n\r\n{}\r\n--graphql\r\n", parts.single())
    }
}
