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
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/**
 * HTTP representations for an endpoint with experimental incremental delivery enabled.
 */
@ExperimentalDefer
enum class IncrementalDelivery {
    JSON,
    GRAPHQL_JSON,
    MULTIPART,
    NOT_ACCEPTABLE;

    companion object {
        /**
         * The boundary is safe because a JSON line cannot start with two hyphens.
         */
        const val CONTENT_TYPE = "multipart/mixed; boundary=graphql; deferSpec=20220824"

        /**
         * Use the framework's parsed Accept ranges. A wildcard never opts a client into streaming.
         */
        fun negotiate(ranges: List<Pair<String, Map<String, String>>>, supportsGraphQLJson: Boolean = false): IncrementalDelivery {
            if (ranges.isEmpty()) return JSON
            val qualities = mutableMapOf<String, Double>()
            for ((type, parameters) in ranges) {
                val params = parameters.mapKeys { it.key.lowercase() }
                val media = type.lowercase()
                if (media == "multipart/mixed" && (params["deferspec"] != "20220824" || "incrementalspec" in params)) continue
                val quality = params["q"]?.let { it.toDoubleOrNull() ?: 0.0 } ?: 1.0
                if (quality in 0.0..1.0) qualities.merge(media, quality, ::maxOf)
            }
            val wildcard = qualities["application/*"] ?: qualities["*/*"] ?: 0.0
            val json = qualities["application/json"] ?: wildcard
            val graphql = if (supportsGraphQLJson) qualities["application/graphql-response+json"] ?: wildcard else 0.0
            val multipart = qualities["multipart/mixed"] ?: 0.0
            return when {
                multipart > 0 && multipart >= maxOf(json, graphql) -> MULTIPART
                graphql > 0 && (graphql > json || (graphql == json && "application/graphql-response+json" in qualities)) -> GRAPHQL_JSON
                json > 0 -> JSON
                else -> NOT_ACCEPTABLE
            }
        }

        /**
         * Include the following delimiter in each flush so MIME readers can finish the current part
         * before the next resolver completes. A failed publisher leaves the stream incomplete.
         */
        fun multipart(results: Flow<Map<String, Any?>>, serialize: (Map<String, Any?>) -> String): Flow<String> = flow {
            var prefix = "\r\n--graphql\r\n"
            results.collect { result ->
                val suffix = if (result["hasNext"] == true) "\r\n" else "--\r\n"
                emit("${prefix}Content-Type: application/json; charset=utf-8\r\n\r\n${serialize(result)}\r\n--graphql$suffix")
                prefix = ""
            }
        }
    }
}
