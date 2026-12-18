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
import io.ktor.utils.io.core.remaining
import io.ktor.utils.io.readLineStrict
import io.ktor.utils.io.readLineStrictTo
import io.ktor.utils.io.readRemaining
import io.ktor.utils.io.readUntil
import io.ktor.utils.io.writer
import kotlinx.coroutines.channels.SendChannel
import kotlinx.coroutines.coroutineScope
import kotlinx.io.bytestring.ByteString
import kotlinx.io.readString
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
internal suspend fun SendChannel<JsonObject>.readIncrementalResponse(input: ByteReadChannel, type: ContentType?, contentLength: Long?) {
    requireNotNull(type) { "Missing response Content-Type" }
    when {
        type.match(ContentType.Application.Json) -> {
            require(contentLength == null || contentLength <= MAX_PART_SIZE) { "JSON response exceeds $MAX_PART_SIZE bytes" }
            val body = input.readRemaining(MAX_PART_SIZE + 1)
            input.closedCause?.let { throw it }
            require(body.remaining <= MAX_PART_SIZE) { "JSON response exceeds $MAX_PART_SIZE bytes" }
            contentLength?.let { length ->
                if (length != body.remaining) throw EOFException("Incomplete JSON response")
            }
            val result = Json.parseToJsonElement(body.readString()).jsonObject
            require("hasNext" !in result || result["hasNext"] == JsonPrimitive(false)) {
                "A single JSON response cannot have pending results"
            }
            send(result)
        }
        type.match(ContentType.MultiPart.Mixed) -> readDeferredParts(input, type)
        else -> error("Unexpected GraphQL content type: $type")
    }
}

/**
 * Read through the delimiter of each JSON part before emitting it. Ktor's generic MIME parser
 * accepts EOF in place of a closing boundary, which can hide a truncated GraphQL response.
 */
private suspend fun SendChannel<JsonObject>.readDeferredParts(input: ByteReadChannel, type: ContentType) {
    require(type.parameter("incrementalSpec") == null && type.parameter("deferSpec") == "20220824") {
        "Unsupported incremental delivery version"
    }
    val boundary = requireNotNull(type.parameter("boundary")) { "Missing multipart boundary" }
    require(boundary.isNotBlank() && boundary.length <= 70) { "Invalid multipart boundary" }
    val delimiter = "--$boundary"
    val first = input.readLineStrict(MAX_HEADER_SIZE)
    val opening = if (first == "") input.readLineStrict(MAX_HEADER_SIZE) else first
    require(opening?.trimEnd(' ', '\t') == delimiter) { "Invalid opening boundary" }

    val separator = ByteString("\r\n$delimiter".toByteArray())
    var initial = true
    do {
        input.readPartHeaders()
        // A UTF-8 code point may span multiple network reads. Decode only after finding the boundary.
        val body = coroutineScope {
            writer { input.readUntil(separator, channel, MAX_PART_SIZE) }.channel.readRemaining()
        }
        val more = input.readBoundarySuffix()
        val result = Json.parseToJsonElement(body.readString()).jsonObject
        require(result["hasNext"] == JsonPrimitive(more) || (initial && !more && "hasNext" !in result && "incremental" !in result)) {
            "Inconsistent hasNext and multipart boundary"
        }
        send(result)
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

private suspend fun ByteReadChannel.readBoundarySuffix(): Boolean {
    val line = StringBuilder()
    val terminated = try {
        readLineStrictTo(line, MAX_HEADER_SIZE) >= 0
    } catch (e: EOFException) {
        // RFC 2046 section 5.1.1 permits EOF after the closing delimiter and optional padding.
        if (closedCause != null) throw e
        false
    }
    val suffix = line.trimEnd(' ', '\t').toString()
    require(suffix == "--" || (terminated && suffix.isEmpty())) { "Invalid multipart delimiter" }
    return suffix.isEmpty()
}
