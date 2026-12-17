package com.expediagroup.graphql.generated

import com.expediagroup.graphql.client.Generated
import com.expediagroup.graphql.client.types.GraphQLClientRequest
import com.expediagroup.graphql.generated.deferred.BasicInterface
import com.expediagroup.graphql.generated.deferred.ComplexObject
import com.expediagroup.graphql.generated.deferred.ComplexObject2
import com.expediagroup.graphql.generated.deferred.ComplexObject3
import com.fasterxml.jackson.`annotation`.JsonProperty
import kotlin.String
import kotlin.reflect.KClass

public const val DEFERRED: String =
    "query Deferred {\n  required: complexObjectQuery { name }\n  optional: complexObjectQuery { ... on ComplexObject @defer { name @include(if: false) } }\n  interfaceQuery {\n    __typename\n    ... @defer { id }\n    ... on FirstInterfaceImplementation { ... @defer { intValue } }\n    ...Second @defer\n  }\n  ... @defer(label: \"root\") {\n    complexObjectQuery {\n      ...Identity\n      details { id }\n      ... @defer { id name }\n      ...Details @defer\n    }\n  }\n}\nfragment Identity on ComplexObject { id }\nfragment Details on ComplexObject { details { ... @defer { value } } }\nfragment Second on SecondInterfaceImplementation { floatValue }"

@Generated
public class Deferred : GraphQLClientRequest<Deferred.Result> {
  override val query: String = DEFERRED

  override val operationName: String = "Deferred"

  override fun responseType(): KClass<Deferred.Result> = Deferred.Result::class

  @Generated
  public data class Result(
    /**
     * Query returning an object that references another object
     */
    @get:JsonProperty(value = "required")
    public val required: ComplexObject,
    /**
     * Query returning an object that references another object
     */
    @get:JsonProperty(value = "optional")
    public val optional: ComplexObject2,
    /**
     * Query returning an interface
     */
    @get:JsonProperty(value = "interfaceQuery")
    public val interfaceQuery: BasicInterface,
    /**
     * Query returning an object that references another object
     */
    @get:JsonProperty(value = "complexObjectQuery")
    public val complexObjectQuery: ComplexObject3,
  )
}
