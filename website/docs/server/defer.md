---
id: defer
title: Incremental delivery with @defer
---

An inline fragment or fragment spread marked with `@defer` lets a client render the first fields while other fields are still resolving.
The same GraphQL operation, context values and DataLoader registry serve the initial result and all patches.

:::caution Experimental
The [GraphQL proposal](https://github.com/graphql/graphql-wg/blob/main/rfcs/DeferStream.md) and
[HTTP transport](https://github.com/graphql/graphql-over-http/blob/main/rfcs/IncrementalDelivery.md) are evolving.
GraphQL Java 26.1 produces path-based patches. These servers negotiate **only** `multipart/mixed; deferSpec=20220824`.
They do not negotiate `incrementalSpec=v0.1` or the `pending`, `id` and `completed` format of `incrementalSpec=v0.2`.
There is no `@stream` support.
:::

## Enable delivery

The feature is off by default. Use a non-federated server with automatic GraphQL Java DataLoader dispatch.
The servers reject combinations with federation or `SYNC_EXHAUSTION` batching at startup.

**Spring WebFlux** uses the configured JSON encoder for each part.

```yaml
graphql:
  packages:
    - com.example
  defer:
    enabled: true
```

**Ktor** uses the GraphQL plugin's Jackson settings followed by the route's Jackson settings for multipart parts.
An application-wide ContentNegotiation mapper is not automatically reused. Share its configuration explicitly.

```kotlin
@OptIn(ExperimentalDefer::class)
fun Application.configureGraphQL() {
    install(GraphQL) {
        schema {
            packages = listOf("com.example")
            queries = listOf(HelloQueryService())
        }
        server { deferEnabled = true }
    }
    routing { graphQLPostRoute() }
}
```

Alternatively set `graphql.server.defer.enabled=true` in Ktor configuration.
The [Ktor example](https://github.com/ExpediaGroup/graphql-kotlin/tree/master/examples/server/ktor-server) reads `GRAPHQL_DEFER_ENABLED`.

With a custom schema, set `SchemaGeneratorConfig.deferEnabled` to advertise the directive in introspection and printed SDL.
GraphQL Java always installs the directive internally, so hiding it does not reject a query.
A regular JSON request resolves all selected fields in one response.

**Before enabling**, check any overrides of `GraphQLServer.execute` or `GraphQLRequestHandler.executeRequest`.
Multipart requests use the separate `executeIncrementally` methods. Apply authorization and auditing to both paths
or enforce them in shared HTTP middleware, the context factory or instrumentation.
Result instrumentation must preserve `IncrementalExecutionResult` and its publisher when adding extensions.
Use `result.transform` rather than constructing a plain result. GraphQL Java 26.1's `TracingInstrumentation` is incompatible.

## Request and response

```graphql
query Greeting($later: Boolean!) {
  __typename
  ... @defer(if: $later, label: "greeting") {
    hello
  }
}
```

```http
POST /graphql HTTP/1.1
Content-Type: application/json
Accept: multipart/mixed; deferSpec=20220824, application/json

{"query":"query Greeting($later: Boolean!) { __typename ... @defer(if: $later, label: \"greeting\") { hello } }","variables":{"later":true}}
```

The response below omits HTTP chunk framing. Each part ends with a delimiter, so a MIME parser can finish reading
the initial data before another patch arrives.

```http
HTTP/1.1 200 OK
Content-Type: multipart/mixed; boundary=graphql; deferSpec=20220824
Vary: Accept


--graphql
Content-Type: application/json; charset=utf-8

{"data":{"__typename":"Query"},"hasNext":true}
--graphql
Content-Type: application/json; charset=utf-8

{"hasNext":false,"incremental":[{"path":[],"label":"greeting","data":{"hello":"World!"}}]}
--graphql--
```

Send a single operation. Use JSON for batches and WebSockets for subscriptions.
When multipart wins negotiation, an ordinary operation or `if: false` produces one complete part.
If only an unsupported multipart version is acceptable, an enabled endpoint returns HTTP 406.
Include `application/json` to allow a complete JSON response instead.

## Reading results

[Apollo Client](https://www.apollographql.com/docs/react/data/defer) 4.3.11 was tested with `Defer20220824Handler`.
Apollo Kotlin 4.4.4 also received the initial and merged results with `toFlow()`.
The GraphQL Kotlin Ktor client can expose individual JSON envelopes. It accepts JSON parts up to 16 MiB with a separate header limit of 8,192 characters.

```kotlin
client.executeIncrementally(request).collect { payload ->
    payload["data"]?.let { renderInitial(it) }
    payload["incremental"]?.jsonArray?.forEach { patch -> applyPatch(patch.jsonObject) }
}
```

The callbacks above are application code. Each collection sends a full POST using the configured request serializer.
This API does not perform the automatic persisted query handshake. The server can execute an already cached document
with either representation. The Spring WebClient continues to use the single-response API.
The client exposes `JsonObject` values so a missing key is distinct from an explicit `JsonNull`.
A non-null field in a generated model can be missing until its patch arrives. Keep the generated type unchanged and
decode it only after assembling complete data. The client does not merge patches automatically.
The generator combines overlapping fields from deferred fragments in the complete result type.
Avoid mixing deferred fragments and fragments with `@skip` or `@include` in one selection set.
The generator rejects these combinations and repeated conditional fields it cannot merge safely. Use `@defer(if: ...)` when a condition controls delivery timing.
Follow each `path` from the root, using response names and zero-based list indexes. Merge the patch's fields at that location.
A label may occur under multiple list entries. Do not use a label alone as a cache key.
Use unique literal labels in queries. Use `@defer` only in queries and do not depend on complete draft validation. GraphQL Java 26.1 can accept repeated labels and variables as labels.

## Limit the amount of deferred work

Enforce pagination in resolvers and limit how many fragments a query can expand across nested lists.
GraphQL Java 26.1 can queue completed patches even when the consumer requests one at a time.
Its recursive processing of large numbers of synchronously completed fragments can exhaust the JVM stack
and leave the publisher without a terminal signal. The threshold depends on the JVM and the query.

Set a request deadline at the client or gateway. For example, wrap the entire collection in a timeout
appropriate for the operation. Treat a timeout as an incomplete response.

```kotlin
withTimeout(30_000) {
    client.executeIncrementally(request).collect { payload -> handlePayload(payload) }
}
```

## Errors and operations

- Inspect both initial and patch-level `errors`. A non-null violation can yield a patch with `data: null`.
  Preserve the error path. Never treat a missing closing boundary or a failed publisher as a successful completion.
- Cancel collection to stop the subscription and request-scoped Kotlin work. Cancellation is cooperative.
  Already running external futures may continue. The adapters flush each part individually.
- Disable response buffering in reverse proxies and load balancers. Check compression settings and idle timeouts.
  Verify with `curl --no-buffer` through the deployed route, including any gateway.
