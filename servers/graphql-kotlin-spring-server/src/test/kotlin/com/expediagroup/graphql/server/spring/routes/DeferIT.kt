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

package com.expediagroup.graphql.server.spring.routes

import com.expediagroup.graphql.server.operations.Query
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import tools.jackson.databind.JsonNode
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.net.HttpURLConnection
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = ["graphql.packages=com.expediagroup.graphql.server.spring.routes", "graphql.defer.enabled=true"]
)
@EnableAutoConfiguration
class DeferIT {
    @Configuration
    class TestConfiguration {
        @Bean
        fun query() = DeferredQuery()
    }

    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var query: DeferredQuery

    class DeferredQuery : Query {
        internal val disconnected = CompletableDeferred<Unit>()
        internal val waiting = CompletableDeferred<Unit>()

        suspend fun blocked(): String = try {
            waiting.complete(Unit)
            awaitCancellation()
        } finally {
            disconnected.complete(Unit)
        }

        internal val started = CompletableDeferred<Unit>()
        internal val gate = CompletableDeferred<String>()

        fun fast(): String = "東京"

        suspend fun slow(): String {
            started.complete(Unit)
            return gate.await()
        }
    }

    private val mapper = jacksonObjectMapper()

    private fun request(accept: String, field: String = "slow", batch: Boolean = false): HttpURLConnection {
        val connection = URI("http://127.0.0.1:$port/graphql").toURL().openConnection() as HttpURLConnection
        connection.readTimeout = 10000
        connection.doOutput = true
        connection.setRequestProperty("Content-Type", "application/json")
        connection.setRequestProperty("Accept", accept)
        connection.outputStream.use {
            val operation = """{"query":"{ fast ... @defer { $field } }"}"""
            it.write((if (batch) "[$operation]" else operation).toByteArray())
        }
        return connection
    }

    @Test
    fun `flush the initial part before completing the deferred resolver`() = runBlocking {
        val connection = request("application/json, multipart/mixed; deferSpec=20220824")
        assertEquals(200, connection.responseCode)
        assertTrue(connection.contentType.startsWith("multipart/mixed"))
        assertTrue(connection.contentType.contains("boundary=graphql"))
        assertTrue(connection.contentType.contains("deferSpec=20220824", ignoreCase = true))
        connection.inputStream.bufferedReader(Charsets.UTF_8).use { reader ->
            fun readPart(): JsonNode {
                assertEquals("Content-Type: application/json; charset=utf-8", reader.readLine())
                assertEquals("", reader.readLine())
                return mapper.readTree(reader.readLine())
            }

            assertEquals("", reader.readLine())
            assertEquals("--graphql", reader.readLine())
            val initial = readPart()
            assertEquals("東京", initial.at("/data/fast").asString())
            assertFalse(initial["data"].has("slow"))
            assertTrue(initial["hasNext"].asBoolean())
            assertEquals("--graphql", reader.readLine())
            withTimeout(10000) { query.started.await() }
            assertFalse(query.gate.isCompleted)
            query.gate.complete("完了")
            val last = readPart()
            assertEquals("完了", last.at("/incremental/0/data/slow").asString())
            assertFalse(last["hasNext"].asBoolean())
            assertEquals("--graphql--", reader.readLine())
            assertNull(reader.readLine())
        }
    }

    @Test
    fun `use JSON if accepted when the requested multipart version is unsupported`() {
        val fallback = request("multipart/mixed; incrementalSpec=v0.2, application/json", "other: fast")
        assertTrue(fallback.contentType.startsWith("application/json"))
        fallback.inputStream.use { assertEquals("東京", mapper.readTree(it).at("/data/other").asString()) }
        assertEquals(406, request("multipart/mixed; incrementalSpec=v0.2", "other: fast").responseCode)
    }

    @Test
    fun `a batch requires an acceptable JSON representation`() {
        val accept = "multipart/mixed; deferSpec=20220824"
        val batch = request("$accept, application/json", "other: fast", batch = true)
        assertEquals(200, batch.responseCode)
        assertTrue(batch.contentType.startsWith("application/json"))
        batch.inputStream.use { assertEquals("東京", mapper.readTree(it).at("/0/data/other").asString()) }
        assertEquals(406, request(accept, "other: fast", batch = true).responseCode)
    }

    @Test
    fun `disconnecting cancels a suspended resolver`() = runBlocking {
        val cancelled = request("multipart/mixed; deferSpec=20220824", "blocked")
        assertEquals(200, cancelled.responseCode)
        withTimeout(10000) { query.waiting.await() }
        assertFalse(query.disconnected.isCompleted)
        cancelled.disconnect()
        withTimeout(10000) { query.disconnected.await() }
    }
}
