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
import com.expediagroup.graphql.server.types.GraphQLServerResponse
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/**
 * The HTTP response selected for an endpoint with experimental incremental delivery enabled.
 */
@ExperimentalDefer
sealed class IncrementalDelivery {
    /** A complete response, including batches, encoded using the negotiated JSON media type. */
    class Json internal constructor(val response: GraphQLServerResponse, val useGraphQLResponseMediaType: Boolean) : IncrementalDelivery()

    /** None of the accepted media types can represent this operation. */
    object NotAcceptable : IncrementalDelivery()

    /** A single operation with an initial result and optional deferred payloads. */
    class Multipart internal constructor(private val results: Flow<Map<String, Any?>>) : IncrementalDelivery() {
        /**
         * Include the following delimiter in each part so the transport can flush a complete MIME part.
         * A failed publisher leaves the stream incomplete.
         */
        fun parts(serialize: (Map<String, Any?>) -> String): Flow<String> = flow {
            var prefix = "\r\n--$BOUNDARY\r\n"
            results.collect { result ->
                val suffix = if (result["hasNext"] == true) "\r\n" else "--\r\n"
                emit("${prefix}Content-Type: application/json; charset=utf-8\r\n\r\n${serialize(result)}\r\n--$BOUNDARY$suffix")
                prefix = ""
            }
        }
    }

    internal enum class Format { JSON, GRAPHQL_JSON, MULTIPART, NOT_ACCEPTABLE }

    companion object {
        private const val BOUNDARY = "graphql"
        private const val DEFER_SPEC = "20220824"
        private val qualityValue = Regex("""0(?:\.[0-9]{0,3})?|1(?:\.0{0,3})?""")

        /** The boundary and protocol version used by [Multipart.parts]. */
        const val CONTENT_TYPE = "multipart/mixed; boundary=$BOUNDARY; deferSpec=$DEFER_SPEC"

        // A wildcard can select JSON, but only an explicit version can opt a client into streaming.
        internal fun negotiate(
            ranges: List<Pair<String, Map<String, String>>>,
            supportsGraphQLJson: Boolean = false,
            supportsMultipart: Boolean = true
        ): Format {
            if (ranges.isEmpty()) return Format.JSON
            val qualities = mutableMapOf<String, Double>()
            for ((type, parameters) in ranges) {
                val params = parameters.mapKeys { it.key.lowercase() }
                val media = type.lowercase()
                if (media == "multipart/mixed") {
                    if (params["deferspec"] != DEFER_SPEC || "incrementalspec" in params) continue
                    if ("boundary" in params && params["boundary"] != BOUNDARY) continue
                }
                val quality = params["q"]?.let { if (qualityValue.matches(it)) it.toDouble() else 0.0 } ?: 1.0
                qualities.merge(media, quality, ::maxOf)
            }
            val wildcard = qualities["application/*"] ?: qualities["*/*"] ?: 0.0
            val json = qualities["application/json"] ?: wildcard
            val graphql = if (supportsGraphQLJson) qualities["application/graphql-response+json"] ?: wildcard else 0.0
            val multipart = if (supportsMultipart) qualities["multipart/mixed"] ?: 0.0 else 0.0
            return when {
                multipart > 0 && multipart >= maxOf(json, graphql) -> Format.MULTIPART
                graphql > 0 && (graphql > json || (graphql == json && "application/graphql-response+json" in qualities)) -> Format.GRAPHQL_JSON
                json > 0 -> Format.JSON
                else -> Format.NOT_ACCEPTABLE
            }
        }
    }
}
