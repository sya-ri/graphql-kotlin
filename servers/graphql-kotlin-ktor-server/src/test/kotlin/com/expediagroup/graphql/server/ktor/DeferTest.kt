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

package com.expediagroup.graphql.server.ktor

import com.expediagroup.graphql.generator.ExperimentalDefer
import com.expediagroup.graphql.server.operations.Query
import io.ktor.server.application.Application
import io.ktor.server.application.install
import io.ktor.server.cio.CIO
import io.ktor.server.engine.embeddedServer
import io.ktor.server.http.HttpRequestLifecycle
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import tools.jackson.databind.JsonNode
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.net.HttpURLConnection
import java.net.URI
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@OptIn(ExperimentalDefer::class)
class DeferTest {
    @Test
    fun `negotiate, flush and cancel incremental responses over HTTP`() = runBlocking {
        val server = embeddedServer(CIO, host = "127.0.0.1", port = 0) {
            configureGraphQL()
        }.start(wait = false)
        try {
            val port = server.engine.resolvedConnectors().single().port
            verifyDelivery(port)
            verifyNegotiation(port)
            verifyCancellation(port)
        } finally {
            query.gate.cancel()
            server.stop(0, 1000)
        }
    }

    @Test
    fun `reuse the application request lifecycle when defer is enabled`() = testApplication {
        application {
            install(HttpRequestLifecycle) { cancelCallOnClose = true }
            configureGraphQL()
        }
        startApplication()
    }

    private fun Application.configureGraphQL() {
        install(GraphQL) {
            schema {
                packages = listOf(DeferTest::class.java.packageName)
                queries = listOf(query)
            }
            server { deferEnabled = true }
        }
        routing {
            graphQLGetRoute()
            graphQLPostRoute()
        }
    }

    private val query = DeferredQuery()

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

    private fun request(port: Int, accept: String, field: String = "slow", batch: Boolean = false): HttpURLConnection {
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

    private suspend fun verifyDelivery(port: Int) {
        val connection = request(port, "application/json, multipart/mixed; deferSpec=20220824")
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

    private fun verifyNegotiation(port: Int) {
        val get = URI("http://127.0.0.1:$port/graphql?query=%7Bfast%7D").toURL().openConnection() as HttpURLConnection
        get.readTimeout = 10000
        get.setRequestProperty("Accept", "multipart/mixed; deferSpec=20220824")
        assertTrue(get.contentType.startsWith("multipart/mixed"))
        get.inputStream.bufferedReader(Charsets.UTF_8).use {
            val body = it.readText()
            assertTrue(body.contains("""{"data":{"fast":"東京"}}"""))
            assertTrue(body.endsWith("--graphql--\r\n"))
        }

        val fallback = request(port, "multipart/mixed; incrementalSpec=v0.2, application/json", "other: fast")
        assertTrue(fallback.contentType.startsWith("application/json"))
        fallback.inputStream.use { assertEquals("東京", mapper.readTree(it).at("/data/other").asString()) }
        assertEquals(406, request(port, "multipart/mixed; incrementalSpec=v0.2", "other: fast").responseCode)

        val accept = "multipart/mixed; deferSpec=20220824"
        val batch = request(port, "$accept, application/json", "other: fast", batch = true)
        assertEquals(200, batch.responseCode)
        assertTrue(batch.contentType.startsWith("application/json"))
        batch.inputStream.use { assertEquals("東京", mapper.readTree(it).at("/0/data/other").asString()) }
        assertEquals(406, request(port, accept, "other: fast", batch = true).responseCode)
    }

    private suspend fun verifyCancellation(port: Int) {
        val cancelled = request(port, "multipart/mixed; deferSpec=20220824", "blocked")
        assertEquals(200, cancelled.responseCode)
        withTimeout(10000) { query.waiting.await() }
        assertFalse(query.disconnected.isCompleted)
        cancelled.disconnect()
        withTimeout(10000) { query.disconnected.await() }
    }
}
