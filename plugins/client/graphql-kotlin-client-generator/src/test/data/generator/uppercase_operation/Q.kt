package com.expediagroup.graphql.generated

import com.expediagroup.graphql.client.Generated
import com.expediagroup.graphql.client.types.GraphQLClientRequest
import com.fasterxml.jackson.`annotation`.JsonProperty
import kotlin.String
import kotlin.reflect.KClass

@Generated
public class Q : GraphQLClientRequest<Q.Result> {
  override val query: String = """
      |query Q {
      |  listInputQuery(nonNullableIds: [])
      |}
      """.trimMargin()

  override val operationName: String = "Q"

  override fun responseType(): KClass<Q.Result> = Q.Result::class

  @Generated
  public data class Result(
    /**
     * Query accepting list input
     */
    @get:JsonProperty(value = "listInputQuery")
    public val listInputQuery: String? = null,
  )
}
