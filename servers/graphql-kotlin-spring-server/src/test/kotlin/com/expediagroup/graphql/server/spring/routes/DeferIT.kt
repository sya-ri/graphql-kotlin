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

import kotlinx.coroutines.awaitCancellation
import org.springframework.boot.autoconfigure.EnableAutoConfiguration
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.beans.factory.annotation.Autowired
import com.expediagroup.graphql.server.operations.Query
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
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

    @Test
    fun `flush the initial part before completing the deferred resolver`() = runBlocking {
        verifyDelivery(port)
    }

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

    private fun request(port: Int, accept: String, field: String = "slow"): HttpURLConnection {
        val connection = URI("http://127.0.0.1:$port/graphql").toURL().openConnection() as HttpURLConnection
        connection.readTimeout = 10000
        connection.doOutput = true
        connection.setRequestProperty("Content-Type", "application/json")
        connection.setRequestProperty("Accept", accept)
        connection.outputStream.use {
            it.write("""{"query":"{ fast ... @defer { $field } }"}""".toByteArray())
        }
        return connection
    }

    private suspend fun verifyDelivery(port: Int) {
        val connection = request(port, "application/json, multipart/mixed; deferSpec=20220824")
        assertEquals(200, connection.responseCode)
        assertTrue(connection.contentType.startsWith("multipart/mixed"))
        assertTrue(connection.contentType.contains("boundary=graphql"))
        connection.inputStream.bufferedReader(Charsets.UTF_8).use { reader ->
            assertEquals("", reader.readLine())
            assertEquals("--graphql", reader.readLine())
            assertEquals("Content-Type: application/json; charset=utf-8", reader.readLine())
            assertEquals("", reader.readLine())
            val initial = jacksonObjectMapper().readTree(reader.readLine())
            assertEquals("東京", initial.at("/data/fast").asString())
            assertFalse(initial["data"].has("slow"))
            assertTrue(initial["hasNext"].asBoolean())
            assertEquals("--graphql", reader.readLine())
            withTimeout(10000) { query.started.await() }
            assertFalse(query.gate.isCompleted)
            query.gate.complete("完了")
            assertEquals("Content-Type: application/json; charset=utf-8", reader.readLine())
            assertEquals("", reader.readLine())
            val last = jacksonObjectMapper().readTree(reader.readLine())
            assertEquals("完了", last.at("/incremental/0/data/slow").asString())
            assertFalse(last["hasNext"].asBoolean())
            assertEquals("--graphql--", reader.readLine())
            assertNull(reader.readLine())
        }
        val fallback = request(port, "multipart/mixed; incrementalSpec=v0.2, application/json")
        assertTrue(fallback.contentType.startsWith("application/json"))
        fallback.inputStream.use { assertEquals("完了", jacksonObjectMapper().readTree(it).at("/data/slow").asString()) }
        assertEquals(406, request(port, "multipart/mixed; incrementalSpec=v0.2").responseCode)

        val cancelled = request(port, "multipart/mixed; deferSpec=20220824", "blocked")
        assertEquals(200, cancelled.responseCode)
        withTimeout(10000) { query.waiting.await() }
        cancelled.disconnect()
        withTimeout(10000) { query.disconnected.await() }
    }
}
