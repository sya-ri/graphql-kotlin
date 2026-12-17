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

package com.expediagroup.graphql.client.ktor

import io.ktor.utils.io.writer
import io.ktor.utils.io.readRemaining
import io.ktor.utils.io.readUntil
import kotlinx.coroutines.coroutineScope
import kotlinx.io.bytestring.ByteString
import kotlinx.io.readString
import io.ktor.http.contentType
import io.ktor.client.statement.bodyAsChannel
import io.ktor.client.statement.bodyAsText
import io.ktor.client.statement.HttpResponse
import io.ktor.http.ContentType
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readLineStrict
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import java.io.EOFException

private const val MAX_HEADER_SIZE = 8192L
private const val MAX_PART_SIZE = 16L * 1024 * 1024

/**
 * Accept either a complete JSON response or an explicitly versioned multipart response.
 */
internal suspend fun FlowCollector<JsonObject>.readResponse(response: HttpResponse) {
    val type = requireNotNull(response.contentType()) { "Missing response Content-Type" }
    when {
        type.match(ContentType.Application.Json) -> emit(Json.parseToJsonElement(response.bodyAsText()).jsonObject)
        type.match(ContentType.MultiPart.Mixed) -> readDeferredParts(response.bodyAsChannel(), type)
        else -> error("Unexpected GraphQL content type: $type")
    }
}

/**
 * Read through the delimiter of each JSON part before emitting it. Ktor's generic MIME parser
 * accepts EOF in place of a closing boundary, which can hide a truncated GraphQL response.
 */
internal suspend fun FlowCollector<JsonObject>.readDeferredParts(channel: ByteReadChannel, type: ContentType) {
    require(type.parameter("incrementalSpec") == null && type.parameter("deferSpec") == "20220824") {
        "Unsupported incremental delivery version"
    }
    val boundary = requireNotNull(type.parameter("boundary")) { "Missing multipart boundary" }
    require(boundary.isNotBlank() && boundary.length <= 70) { "Invalid multipart boundary" }
    val delimiter = "--$boundary"
    val first = channel.readLineStrict(MAX_HEADER_SIZE)
    require((if (first == "") channel.readLineStrict(MAX_HEADER_SIZE) else first) == delimiter) { "Invalid opening boundary" }

    val separator = ByteString("\r\n$delimiter".toByteArray())
    var initial = true
    do {
        channel.readPartHeaders()
        // A UTF-8 code point may span multiple network reads. Decode only after finding the boundary.
        val input = channel
        val body = coroutineScope {
            writer {
                input.readUntil(separator, this.channel, MAX_PART_SIZE)
                this.channel.flushAndClose()
            }.channel.readRemaining()
        }
        val suffix = channel.readLineStrict(MAX_HEADER_SIZE)
        require(suffix == "" || suffix == "--") { "Invalid multipart delimiter" }
        val more = suffix == ""
        val result = Json.parseToJsonElement(body.readString()).jsonObject
        require(result["hasNext"] == JsonPrimitive(more) || (initial && !more && "hasNext" !in result && "incremental" !in result)) {
            "Inconsistent hasNext and multipart boundary"
        }
        emit(result)
        initial = false
    } while (more)
}

private suspend fun ByteReadChannel.readPartHeaders() {
    var remaining = MAX_HEADER_SIZE
    var json = false
    while (true) {
        val line = readLineStrict(remaining) ?: throw EOFException("Missing part headers")
        if (line.isEmpty()) break
        remaining -= line.length + 2
        if (line.substringBefore(':').equals("Content-Type", ignoreCase = true)) {
            json = ContentType.parse(line.substringAfter(':').trim()).match(ContentType.Application.Json)
        }
    }
    require(json) { "Expected an application/json part" }
}
