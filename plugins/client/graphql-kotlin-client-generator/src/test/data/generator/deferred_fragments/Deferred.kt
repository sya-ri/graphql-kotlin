package com.expediagroup.graphql.generated

import com.expediagroup.graphql.client.Generated
import com.expediagroup.graphql.client.types.GraphQLClientRequest
import com.expediagroup.graphql.generated.deferred.BasicInterface
import com.expediagroup.graphql.generated.deferred.BasicUnion
import com.fasterxml.jackson.`annotation`.JsonProperty
import kotlin.String
import kotlin.reflect.KClass

public const val DEFERRED: String =
    "query Deferred {\n  interfaceQuery {\n    __typename\n    ... @defer { id }\n    ... on FirstInterfaceImplementation { ... @defer { intValue } }\n    ...Second @defer\n  }\n  ... @defer(label: \"root\") {\n    unionQuery {\n      __typename\n      ... on BasicObject { id }\n      ... on ComplexObject {\n        id\n        ...Identity\n        details { id }\n      }\n      ...Details @defer\n    }\n  }\n}\nfragment Identity on ComplexObject { ... @defer { id name } }\nfragment Details on ComplexObject {\n  ...Identity\n  details { ... @defer { value } }\n}\nfragment Second on SecondInterfaceImplementation { floatValue }"

@Generated
public class Deferred : GraphQLClientRequest<Deferred.Result> {
  override val query: String = DEFERRED

  override val operationName: String = "Deferred"

  override fun responseType(): KClass<Deferred.Result> = Deferred.Result::class

  @Generated
  public data class Result(
    /**
     * Query returning an interface
     */
    @get:JsonProperty(value = "interfaceQuery")
    public val interfaceQuery: BasicInterface,
    /**
     * Query returning union
     */
    @get:JsonProperty(value = "unionQuery")
    public val unionQuery: BasicUnion,
  )
}
