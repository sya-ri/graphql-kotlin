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

    do {
        channel.readPartHeaders()
        val body = StringBuilder()
        var line = channel.readLineStrict(MAX_PART_SIZE)
        while (line != delimiter && line != "$delimiter--") {
            if (line == null) throw EOFException("Missing multipart boundary")
            body.appendLine(line)
            line = channel.readLineStrict(MAX_PART_SIZE - body.length)
        }
        val result = Json.parseToJsonElement(body.toString()).jsonObject
        val more = line == delimiter
        require(result["hasNext"] == JsonPrimitive(more) || (!more && "hasNext" !in result && "incremental" !in result)) {
            "Inconsistent hasNext and multipart boundary"
        }
        emit(result)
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
