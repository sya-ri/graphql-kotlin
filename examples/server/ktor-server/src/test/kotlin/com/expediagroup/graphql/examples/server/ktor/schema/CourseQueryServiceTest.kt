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

package com.expediagroup.graphql.examples.server.ktor.schema

import com.expediagroup.graphql.dataloader.KotlinDataLoaderRegistryFactory
import com.expediagroup.graphql.examples.server.ktor.schema.dataloaders.BookDataLoader
import com.expediagroup.graphql.examples.server.ktor.schema.dataloaders.CourseDataLoader
import com.expediagroup.graphql.examples.server.ktor.schema.dataloaders.UniversityDataLoader
import com.expediagroup.graphql.generator.SchemaGeneratorConfig
import com.expediagroup.graphql.generator.TopLevelObject
import com.expediagroup.graphql.generator.toSchema
import graphql.GraphQL
import graphql.GraphQLContext
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class CourseQueryServiceTest {
    @Test
    fun `search results follow the requested IDs and omit missing records`() {
        val schema = toSchema(
            SchemaGeneratorConfig(listOf(javaClass.packageName)),
            listOf(TopLevelObject(CourseQueryService()), TopLevelObject(BookQueryService()), TopLevelObject(UniversityQueryService()))
        )
        val loaders = KotlinDataLoaderRegistryFactory(CourseDataLoader, BookDataLoader, UniversityDataLoader)
        val result = GraphQL.newGraphQL(schema).build().execute {
            it.query(
                """
                {
                  searchCourses(params: { ids: [3, 99, 1, 3] }) { id books { id } university { id } }
                  searchBooks(params: { ids: [2, 99] }) { id }
                  searchUniversities(params: { ids: [99, 1] }) { id }
                }
                """.trimIndent()
            ).dataLoaderRegistry(loaders.generate(GraphQLContext.getDefault()))
        }

        assertEquals(emptyList(), result.errors)
        val biology = mapOf("id" to 1, "books" to listOf(mapOf("id" to 1), mapOf("id" to 2)), "university" to mapOf("id" to 1))
        val computing = mapOf("id" to 3, "books" to listOf(mapOf("id" to 3), mapOf("id" to 4)), "university" to mapOf("id" to 1))
        val expected = mapOf(
            "searchCourses" to listOf(computing, biology, computing),
            "searchBooks" to listOf(mapOf("id" to 2)),
            "searchUniversities" to listOf(mapOf("id" to 1))
        )
        assertEquals(expected, result.getData())
    }
}
