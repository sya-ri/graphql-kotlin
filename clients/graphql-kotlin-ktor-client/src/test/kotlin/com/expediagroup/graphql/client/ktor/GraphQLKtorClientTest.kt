/*
 * Copyright 2023 Expedia, Inc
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

package com.expediagroup.graphql.client.ktor

import com.expediagroup.graphql.client.jackson.GraphQLClientJacksonSerializer
import com.expediagroup.graphql.client.jackson.types.JacksonGraphQLError
import com.expediagroup.graphql.client.jackson.types.JacksonGraphQLResponse
import com.expediagroup.graphql.client.jackson.types.JacksonGraphQLSourceLocation
import com.expediagroup.graphql.client.serialization.GraphQLClientKotlinxSerializer
import com.expediagroup.graphql.client.serialization.serializers.AnyKSerializer
import com.expediagroup.graphql.client.serialization.types.KotlinxGraphQLError
import com.expediagroup.graphql.client.serialization.types.KotlinxGraphQLResponse
import com.expediagroup.graphql.client.serialization.types.KotlinxGraphQLSourceLocation
import com.expediagroup.graphql.client.types.AutomaticPersistedQueriesSettings
import com.expediagroup.graphql.client.types.GraphQLClientRequest
import com.expediagroup.graphql.client.types.GraphQLClientResponse
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.MappingBuilder
import com.github.tomakehurst.wiremock.client.WireMock
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import com.github.tomakehurst.wiremock.matching.EqualToJsonPattern
import com.github.tomakehurst.wiremock.matching.EqualToPattern
import com.sun.net.httpserver.HttpServer
import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttp
import io.ktor.client.plugins.ResponseException
import io.ktor.client.plugins.ServerResponseException
import io.ktor.client.plugins.logging.DEFAULT
import io.ktor.client.plugins.logging.LogLevel
import io.ktor.client.plugins.logging.Logger
import io.ktor.client.plugins.logging.Logging
import io.ktor.client.request.header
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.network.sockets.SocketTimeoutException
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.single
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.io.EOFException
import java.io.IOException
import java.net.InetSocketAddress
import java.net.URL
import java.util.concurrent.TimeUnit
import kotlin.reflect.KClass
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@OptIn(ExperimentalDeferClient::class)
@Suppress("EXPERIMENTAL_API_USAGE")
class GraphQLKtorClientTest {

    private val json = Json
    private val objectMapper = jacksonObjectMapper()

    private val incrementalType = "multipart/mixed; boundary=abc; deferSpec=20220824"
    private val firstPart = "--abc\r\nContent-Type: application/json\r\n\r\n" +
        """{"data":{"nullable":null},"hasNext":true}""" + "\r\n--abc\r\n"

    @Test
    fun `incremental results distinguish missing non-null fields from nulls`() = runBlocking {
        val last = """{"incremental":[{"path":[],"label":"name","data":{"helloWorld":"世界"}}],"hasNext":false}"""
        stubDelivery(incrementalType, firstPart + "content-type: application/json; charset=utf-8\r\n\r\n$last\r\n--abc--\r\n")
        for (serializer in listOf(GraphQLClientJacksonSerializer(), GraphQLClientKotlinxSerializer())) {
            GraphQLKtorClient(URL("${wireMockServer.baseUrl()}/graphql"), serializer = serializer).use { client ->
                val results = client.executeIncrementally(HelloWorldQuery()).toList()
                assertEquals(2, results.size)
                val data = results.first().getValue("data").jsonObject
                assertNull(data["helloWorld"])
                assertEquals(JsonNull, data["nullable"])
                assertEquals(Json.parseToJsonElement(last), results.last())
            }
        }
    }

    @Test
    fun `incremental request accepts JSON and rejects truncated or unsupported responses`() = runBlocking {
        GraphQLKtorClient(URL("${wireMockServer.baseUrl()}/graphql"), serializer = GraphQLClientJacksonSerializer()).use { client ->
            val flow = client.executeIncrementally(HelloWorldQuery())
            val json = """{"data":{"helloWorld":"hello"}}"""
            stubDelivery("application/json", json)
            val single = flow.single()
            assertEquals(Json.parseToJsonElement(json), single)
            stubDelivery("application/json", """{"data":{},"hasNext":true}""")
            assertFailsWith<IllegalArgumentException> { flow.single() }

            stubDelivery(incrementalType, firstPart + "Content-Type: application/json\r\n\r\n$json\r\n")
            assertEquals("true", flow.first()["hasNext"].toString())
            var received = 0
            assertFailsWith<IOException> { flow.collect { received++ } }
            assertEquals(1, received)
            for (type in listOf("multipart/mixed; incrementalSpec=v0.2", "multipart/mixed; deferSpec=20220824")) {
                stubDelivery(type, firstPart)
                assertFailsWith<IllegalArgumentException> { flow.toList() }
            }
        }
    }

    @Test
    fun `emit the first part while the server is still waiting to send the next`() = withPendingResponse(200) { results, gate ->
        val parts = results.onEach {
            if (it["hasNext"].toString() == "true") gate.complete(Unit)
        }.toList()
        assertEquals(2, parts.size)
    }

    @Test
    fun `fail on an HTTP error without waiting for the rest of the body`() = withPendingResponse(503) { results, _ ->
        val error = assertFailsWith<ResponseException> { results.toList() }
        assertEquals(503, error.response.status.value)
    }

    @Test
    fun `fail malformed parts instead of reporting successful completion`() = runBlocking<Unit> {
        val url = URL("${wireMockServer.baseUrl()}/graphql")
        GraphQLKtorClient(url, serializer = GraphQLClientJacksonSerializer()).use { client ->
            val results = client.executeIncrementally(HelloWorldQuery())
            val header = "--abc\r\nContent-Type: application/json\r\n\r\n"
            val end = "\r\n--abc--\r\n"
            for (content in listOf(
                "--other\r\n",
                "$header{}\r\n--abc",
                "$header{}\r\n--abc-",
                "$header{}\r\n--abc-suffix\r\n",
                "$header{}\r\n--abc--invalid\r\n",
                "$header{\"hasNext\":true}$end",
                "$header{\"hasNext\":false}\r\n--abc\r\n",
                firstPart + "Content-Type: application/json\r\n\r\n{\"data\":{}}$end",
                "--abc\r\nContent-Type: text/plain\r\n\r\n{}$end"
            )) {
                stubDelivery(incrementalType, content)
                assertFailsWith<IllegalArgumentException>(content) { results.toList() }
            }
            stubDelivery(incrementalType, "--abc\r\n")
            assertFailsWith<EOFException> { results.toList() }
            WireMock.stubFor(WireMock.post("/graphql").willReturn(WireMock.aResponse().withBody("{}")))
            assertFailsWith<IllegalArgumentException> { results.toList() }
            stubDelivery(incrementalType.replace("abc", "\" \""), header)
            assertFailsWith<IllegalArgumentException> { results.toList() }
            stubDelivery(incrementalType.replace("abc", "a".repeat(71)), header)
            assertFailsWith<IllegalArgumentException> { results.toList() }
            stubDelivery("text/plain", "not JSON")
            assertFailsWith<IllegalStateException> { results.toList() }
        }
    }

    @Test
    fun `accept closing delimiters with optional padding or no trailing line break`() = runBlocking {
        val url = URL("${wireMockServer.baseUrl()}/graphql")
        GraphQLKtorClient(url).use { client ->
            val results = client.executeIncrementally(HelloWorldQuery())
            val header = "--abc\r\nContent-Type: application/json\r\n\r\n"
            for (suffix in listOf("--", "-- \t", "-- \t\r\n")) {
                stubDelivery(incrementalType, "$header{\r\n\"data\":{}\r\n}\r\n--abc$suffix")
                assertEquals(Json.parseToJsonElement("""{"data":{}}"""), results.single())
            }
        }
    }

    @Test
    fun `check the byte length of a JSON fallback before decoding it`() = runBlocking<Unit> {
        val json = """{"data":{"helloWorld":"世界"}}""".toByteArray()
        suspend fun read(bytes: ByteArray, length: Long?) = channelFlow<JsonObject> {
            readIncrementalResponse(ByteReadChannel(bytes), ContentType.Application.Json, length)
        }.single()

        assertEquals(Json.parseToJsonElement(json.decodeToString()), read(json, json.size.toLong()))
        assertFailsWith<EOFException> { read(json, json.size + 1L) }
        val oversized = json.copyOf(16 * 1024 * 1024 + 1).apply { fill(' '.code.toByte(), json.size) }
        assertFailsWith<IllegalArgumentException> { read(oversized, null) }
        assertFailsWith<IllegalArgumentException> { read(json, oversized.size.toLong()) }
    }

    @Test
    fun `UTF-8 characters can cross network buffer boundaries`() = runBlocking {
        val channel = ByteChannel()
        val json = """{"data":{"helloWorld":"世界"}}"""
        val bytes = "--abc\r\nContent-Type: application/json\r\n\r\n$json\r\n--abc--\r\n".toByteArray()
        launch {
            for (byte in bytes) {
                channel.writeFully(byteArrayOf(byte))
                channel.flush()
                yield()
            }
            channel.flushAndClose()
        }
        val parts = channelFlow<JsonObject> { readIncrementalResponse(channel, ContentType.parse(incrementalType), null) }
        assertEquals(Json.parseToJsonElement(json), parts.toList().single())
    }

    @BeforeEach
    fun setUp() {
        WireMock.reset()
    }

    @Test
    fun `verifies ktor client can execute queries using kotlinx serialization`() {
        val expectedResponse = KotlinxGraphQLResponse(
            data = HelloWorldResult("Hello World!"),
            errors = listOf(
                KotlinxGraphQLError(
                    message = "helloWorld is also throwing an exception",
                    locations = listOf(KotlinxGraphQLSourceLocation(1, 1)),
                    path = listOf("helloWorld"),
                    extensions = mapOf("exceptionExtensionKey" to "JunitCustomValue")
                )
            ),
            extensions = mapOf("extensionKey" to "JUnitValue")
        )
        WireMock.stubFor(stubKotlinxResponse(expectedResponse))

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientKotlinxSerializer()
        )
        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery())
            verifyResponse(expectedResponse, result)
        }
    }

    @Test
    fun `verifies ktor client can execute queries using jackson`() {
        val expectedResponse = JacksonGraphQLResponse(
            data = HelloWorldResult("Hello World!"),
            errors = listOf(
                JacksonGraphQLError(
                    message = "helloWorld is also throwing an exception",
                    locations = listOf(JacksonGraphQLSourceLocation(1, 1)),
                    path = listOf("helloWorld"),
                    extensions = mapOf("exceptionExtensionKey" to "JunitCustomValue")
                )
            ),
            extensions = mapOf("extensionKey" to "JUnitValue")
        )
        WireMock.stubFor(stubJacksonResponse(expectedResponse))

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientJacksonSerializer()
        )
        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery())
            verifyResponse(expectedResponse, result)
        }
    }

    @Test
    fun `verifies ktor client can execute batch requests using kotlinx serialization`() {
        val expectedResponse = listOf(
            KotlinxGraphQLResponse(
                data = HelloWorldResult("Hello World!"),
                errors = listOf(
                    KotlinxGraphQLError(
                        message = "helloWorld is also throwing an exception",
                        locations = listOf(KotlinxGraphQLSourceLocation(1, 1)),
                        path = listOf("helloWorld"),
                        extensions = mapOf("exceptionExtensionKey" to "JunitCustomValue")
                    )
                ),
                extensions = mapOf("extensionKey" to "JUnitValue")
            ),
            KotlinxGraphQLResponse(
                data = GoodbyeWorldResult("Goodbye World!")
            )
        )
        WireMock.stubFor(stubKotlinxResponses(expectedResponse))

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientKotlinxSerializer()
        )
        runBlocking {
            val result: List<GraphQLClientResponse<*>> = client.execute(listOf(HelloWorldQuery(), GoodbyeWorldQuery()))
            verifyResponses(expectedResponse, result)
        }
    }

    @Test
    fun `verifies ktor client can execute batch requests using jackson`() {
        val expectedResponse = listOf(
            JacksonGraphQLResponse(
                data = HelloWorldResult("Hello World!"),
                errors = listOf(
                    JacksonGraphQLError(
                        message = "helloWorld is also throwing an exception",
                        locations = listOf(JacksonGraphQLSourceLocation(1, 1)),
                        path = listOf("helloWorld"),
                        extensions = mapOf("exceptionExtensionKey" to "JunitCustomValue")
                    )
                ),
                extensions = mapOf("extensionKey" to "JUnitValue")
            ),
            JacksonGraphQLResponse(
                data = GoodbyeWorldResult("Goodbye World!")
            )
        )
        WireMock.stubFor(stubJacksonResponse(expectedResponse))

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientJacksonSerializer()
        )
        runBlocking {
            val result: List<GraphQLClientResponse<*>> = client.execute(listOf(HelloWorldQuery(), GoodbyeWorldQuery()))
            verifyResponses(expectedResponse, result)
        }
    }

    @Test
    fun `verifies ktor client instance can be customized`() {
        val expectedResponse = KotlinxGraphQLResponse(data = HelloWorldResult("Hello World!"))
        WireMock.stubFor(stubKotlinxResponse(response = expectedResponse, delayMillis = 50))

        val httpClient = HttpClient(engineFactory = OkHttp) {
            engine {
                config {
                    connectTimeout(10, TimeUnit.MILLISECONDS)
                    readTimeout(10, TimeUnit.MILLISECONDS)
                    writeTimeout(10, TimeUnit.MILLISECONDS)
                }
            }
            install(Logging) {
                logger = Logger.DEFAULT
                level = LogLevel.HEADERS
            }
        }

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            httpClient = httpClient,
            serializer = GraphQLClientKotlinxSerializer()
        )
        runBlocking {
            assertFailsWith(SocketTimeoutException::class) {
                client.execute(HelloWorldQuery())
            }
        }
    }

    @Test
    fun `verifies individual ktor client requests can be customized`() {
        val expectedResponse = KotlinxGraphQLResponse(data = HelloWorldResult("Hello World!"))
        val customHeaderName = "X-Custom-Header"
        val customHeaderValue = "My-Custom-Header-Value"
        WireMock.stubFor(stubKotlinxResponse(expectedResponse).withHeader(customHeaderName, EqualToPattern(customHeaderValue)))

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientKotlinxSerializer()
        )
        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery()) {
                header(customHeaderName, customHeaderValue)
            }

            assertNotNull(result)
            assertNotNull(result.data)
            assertEquals(expectedResponse.data?.helloWorld, result.data?.helloWorld)
            assertNull(result.errors)
            assertNull(result.extensions)
        }
    }

    @Test
    fun `verifies spring web client can execute query using GET with persisted query`() {
        val expectedResponse = JacksonGraphQLResponse(data = HelloWorldResult("Hello World!"))
        WireMock.stubFor(
            WireMock
                .get(WireMock.urlPathEqualTo("/graphql"))
                .withQueryParam(
                    "extension",
                    EqualToJsonPattern(
                        """
                            {
                              "persistedQuery": {
                                "version": 1,
                                "sha256Hash": "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae"
                              }
                            }
                        """.trimIndent(),
                        true,
                        true
                    )
                )
                .withHeader("Content-Type", EqualToPattern("application/x-www-form-urlencoded"))
                .willReturn(
                    WireMock.aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(objectMapper.writeValueAsString(expectedResponse))
                )
        )

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientJacksonSerializer(),
            automaticPersistedQueriesSettings = AutomaticPersistedQueriesSettings(enabled = true)
        )

        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery())

            assertNotNull(result)
            assertNotNull(result.data)
            assertEquals(expectedResponse.data?.helloWorld, result.data?.helloWorld)
            assertNull(result.errors)
            assertNull(result.extensions)
        }
    }

    @Test
    fun `verifies spring web client can execute query using POST with persisted query`() {
        val expectedResponse = JacksonGraphQLResponse(data = HelloWorldResult("Hello World!"))
        WireMock.stubFor(
            WireMock
                .post("/graphql")
                .withHeader("Content-Type", EqualToPattern("application/json"))
                .willReturn(
                    WireMock.aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(objectMapper.writeValueAsString(expectedResponse))
                )
        )

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientJacksonSerializer(),
            automaticPersistedQueriesSettings = AutomaticPersistedQueriesSettings(enabled = true, httpMethod = AutomaticPersistedQueriesSettings.HttpMethod.POST)
        )

        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery())

            assertNotNull(result)
            assertNotNull(result.data)
            assertEquals(expectedResponse.data?.helloWorld, result.data?.helloWorld)
            assertNull(result.errors)
            assertNull(result.extensions)
        }
    }

    @Test
    fun `verifies spring web client can execute query using GET with not persisted query`() {
        val expectedErrorResponse = JacksonGraphQLResponse(
            data = null,
            errors = listOf(
                JacksonGraphQLError(
                    message = "PersistedQueryNotFound"
                )
            ),
            extensions = mapOf("persistedQueryId" to "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae", "classification" to "PersistedQueryNotFound")
        )
        WireMock.stubFor(
            WireMock
                .get(WireMock.urlPathEqualTo("/graphql"))
                .withQueryParam(
                    "extension",
                    EqualToJsonPattern(
                        """
                            {
                              "persistedQuery": {
                                "version": 1,
                                "sha256Hash": "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae"
                              }
                            }
                        """.trimIndent(),
                        true,
                        true
                    )
                )
                .withHeader("Content-Type", EqualToPattern("application/x-www-form-urlencoded"))
                .willReturn(
                    WireMock.aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(objectMapper.writeValueAsString(expectedErrorResponse))
                )
        )

        val expectedResponse = JacksonGraphQLResponse(data = HelloWorldResult("Hello World!"))
        WireMock.stubFor(
            WireMock
                .get(WireMock.urlPathEqualTo("/graphql"))
                .withQueryParam(
                    "query",
                    EqualToJsonPattern(
                        """
                            {
                              "query": "query HelloWorldQuery { helloWorld }",
                              "operationName": "HelloWorld"
                            }
                        """.trimIndent(),
                        true,
                        true
                    )
                )
                .withQueryParam(
                    "extension",
                    EqualToJsonPattern(
                        """
                            {
                              "persistedQuery": {
                                "version": 1,
                                "sha256Hash": "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae"
                              }
                            }
                        """.trimIndent(),
                        true,
                        true
                    )
                )
                .withHeader("Content-Type", EqualToPattern("application/x-www-form-urlencoded"))
                .willReturn(
                    WireMock.aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(objectMapper.writeValueAsString(expectedResponse))
                )
        )

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientJacksonSerializer(),
            automaticPersistedQueriesSettings = AutomaticPersistedQueriesSettings(enabled = true)
        )

        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery())

            assertNotNull(result)
            assertNotNull(result.data)
            assertEquals(expectedResponse.data?.helloWorld, result.data?.helloWorld)
            assertNull(result.errors)
            assertNull(result.extensions)
        }
    }

    @Test
    fun `verifies spring web client can execute query using POST with not persisted query`() {
        val expectedErrorResponse = JacksonGraphQLResponse(
            data = null,
            errors = listOf(
                JacksonGraphQLError(
                    message = "PersistedQueryNotFound"
                )
            ),
            extensions = mapOf("persistedQueryId" to "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae", "classification" to "PersistedQueryNotFound")
        )
        WireMock.stubFor(
            WireMock
                .post("/graphql")
                .withHeader("Content-Type", EqualToPattern("application/json"))
                .withRequestBody(
                    EqualToJsonPattern(
                        """
                            {
                              "operationName":"HelloWorld",
                              "extensions": {
                                "persistedQuery": {
                                  "version": 1,
                                  "sha256Hash": "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae"
                                }
                              }
                            }
                        """.trimIndent(),
                        true,
                        true
                    )
                )
                .willReturn(
                    WireMock.aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(objectMapper.writeValueAsString(expectedErrorResponse))
                )
        )

        val expectedResponse = JacksonGraphQLResponse(data = HelloWorldResult("Hello World!"))
        WireMock.stubFor(
            WireMock
                .post("/graphql")
                .withHeader("Content-Type", EqualToPattern("application/json"))
                .withRequestBody(
                    EqualToJsonPattern(
                        """
                            {
                              "query": "query HelloWorldQuery { helloWorld }",
                              "operationName":"HelloWorld",
                              "extensions": {
                                "persistedQuery": {
                                  "version": 1,
                                  "sha256Hash": "dd79d72356e3cfd09a542b572c3c73e4e8d90c1c7d5c27d74bcff4e7423178ae"
                                }
                              }
                            }
                        """.trimIndent(),
                        true,
                        true
                    )
                )
                .willReturn(
                    WireMock.aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/json")
                        .withBody(objectMapper.writeValueAsString(expectedResponse))
                )
        )

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientJacksonSerializer(),
            automaticPersistedQueriesSettings = AutomaticPersistedQueriesSettings(enabled = true, httpMethod = AutomaticPersistedQueriesSettings.HttpMethod.POST)
        )

        runBlocking {
            val result: GraphQLClientResponse<HelloWorldResult> = client.execute(HelloWorldQuery())

            assertNotNull(result)
            assertNotNull(result.data)
            assertEquals(expectedResponse.data?.helloWorld, result.data?.helloWorld)
            assertNull(result.errors)
            assertNull(result.extensions)
        }
    }

    @Test
    fun `verifies Non-OK HTTP responses will throw error`() {
        WireMock.stubFor(
            WireMock.post("/graphql")
                .willReturn(WireMock.aResponse().withStatus(500).withBody("Internal server error"))
        )

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientKotlinxSerializer()
        )
        val error = assertFailsWith<ServerResponseException> {
            runBlocking {
                client.execute(HelloWorldQuery())
            }
        }
        assertEquals(500, error.response.status.value)
        assertEquals("Internal server error", runBlocking { error.response.bodyAsText() })
    }

    @Test
    fun `verifies response with empty body will throw error`() {
        WireMock.stubFor(
            WireMock.post("/graphql")
                .willReturn(WireMock.aResponse().withStatus(204))
        )

        val client = GraphQLKtorClient(
            url = URL("${wireMockServer.baseUrl()}/graphql"),
            serializer = GraphQLClientKotlinxSerializer()
        )
        assertFailsWith<SerializationException> {
            runBlocking {
                client.execute(HelloWorldQuery())
            }
        }
    }

    private fun withPendingResponse(status: Int, verify: suspend (Flow<JsonObject>, CompletableDeferred<Unit>) -> Unit) {
        val gate = CompletableDeferred<Unit>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/graphql") { exchange ->
            exchange.requestBody.use { it.readBytes() }
            val initial = ("\r\n" + firstPart).toByteArray()
            val last = "Content-Type: application/json\r\n\r\n{\"hasNext\":false}\r\n--abc--\r\n".toByteArray()
            exchange.responseHeaders.add("Content-Type", incrementalType)
            exchange.sendResponseHeaders(status, initial.size.toLong() + last.size)
            exchange.responseBody.use { output ->
                output.write(initial)
                output.flush()
                runBlocking { gate.await() }
                output.write(last)
            }
        }
        server.start()
        try {
            val url = URL("http://127.0.0.1:${server.address.port}/graphql")
            GraphQLKtorClient(url).use { client ->
                runBlocking {
                    withTimeout(10000) { verify(client.executeIncrementally(HelloWorldQuery()), gate) }
                }
            }
        } finally {
            gate.complete(Unit)
            server.stop(0)
        }
    }

    private fun stubDelivery(type: String, content: String) {
        WireMock.stubFor(
            WireMock.post("/graphql")
                .withHeader("Accept", WireMock.containing("deferSpec=20220824"))
                .willReturn(WireMock.aResponse().withHeader("Content-Type", type).withBody(content))
        )
    }

    private fun stubResponse(response: String, delayMillis: Int): MappingBuilder =
        WireMock.post("/graphql")
            .willReturn(
                WireMock.aResponse()
                    .withStatus(200)
                    .withHeader("Content-Type", "application/json")
                    .withBody(response)
                    .withFixedDelay(delayMillis)
            )

    private fun stubKotlinxResponse(response: KotlinxGraphQLResponse<HelloWorldResult>, delayMillis: Int = 0): MappingBuilder =
        stubResponse(json.encodeToString(response), delayMillis)

    private fun stubKotlinxResponses(responses: List<KotlinxGraphQLResponse<*>>, delayMillis: Int = 0): MappingBuilder =
        stubResponse(json.encodeToString(AnyKSerializer, responses), delayMillis)

    private fun stubJacksonResponse(response: Any, delayMillis: Int = 0): MappingBuilder =
        stubResponse(objectMapper.writeValueAsString(response), delayMillis)

    private fun verifyResponse(expected: GraphQLClientResponse<*>, result: GraphQLClientResponse<*>) {
        assertNotNull(result.data)
        assertEquals(expected.data, result.data)
        assertEquals(expected.errors, result.errors)
        assertEquals(expected.extensions, result.extensions)
    }

    private fun verifyResponses(expectedResponses: List<GraphQLClientResponse<*>>, results: List<GraphQLClientResponse<*>>) {
        assertEquals(expectedResponses.size, results.size)
        for ((index, expected) in expectedResponses.withIndex()) {
            val result = results[index]
            verifyResponse(expected, result)
        }
    }

    @Serializable
    data class HelloWorldResult(val helloWorld: String)

    @Serializable
    class HelloWorldQuery : GraphQLClientRequest<HelloWorldResult> {
        override val query: String = "query HelloWorldQuery { helloWorld }"
        override val operationName: String = "HelloWorld"
        override fun responseType(): KClass<HelloWorldResult> = HelloWorldResult::class
    }

    @Serializable
    data class GoodbyeWorldResult(val goodbyeWorld: String)

    @Serializable
    class GoodbyeWorldQuery : GraphQLClientRequest<GoodbyeWorldResult> {
        override val query: String = "query GoodbyeWorldQuery { goodbyeWorld }"
        override val operationName: String = "GoodbyeWorld"
        override fun responseType(): KClass<GoodbyeWorldResult> = GoodbyeWorldResult::class
    }

    companion object {
        internal val wireMockServer: WireMockServer = WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort())

        @BeforeAll
        @JvmStatic
        fun oneTimeSetup() {
            wireMockServer.start()
            WireMock.configureFor(wireMockServer.port())
        }

        @AfterAll
        @JvmStatic
        fun oneTimeTearDown() {
            wireMockServer.stop()
        }
    }
}
