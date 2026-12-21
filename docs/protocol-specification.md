# DACP Protocol Specification

[简体中文](protocol-specification_zh.md) · [Documentation](README.md)

**Status** · Implementation-aligned draft for review · 21 December 2026

DACP (Data Access and Collaboration Protocol) exposes discoverable datasets, reads of named Item views, remote Job execution on a data node, and distributed Job execution through a Union. This specification defines the client-visible Arrow Flight exchange and the member exchange used by a Union. It covers request encoding, authorization, stream completion, and failure handling.

## 1. Conventions and roles

The uppercase requirements **MUST**, **MUST NOT**, **SHOULD**, and **MAY** carry their BCP 14 meanings. Examples use reserved hostnames and illustrative identifiers. Terms and encoding references are listed in §11.

| Role | Responsibility |
| --- | --- |
| Client | Discovers and reads data or submits a Job to one DACP origin |
| Data node | Publishes a catalog and serves Item content. Runs a Job or assigned subjob with an embedded XStream engine |
| Union | Publishes a merged catalog, resolves and authorizes sources, plans member placement, coordinates execution, and relays client results |
| Member | Executes an assigned subjob or serves data under an authenticated relationship with a Union. A Union can serve as a member of another Union |

DACP uses Arrow Flight over TLS. Flight path descriptors contain ordered string components. Flight command descriptors, tickets, action bodies and result bodies contain the octets specified for each operation. JSON is UTF-8. Ticket types used for Item reads and Union operations have distinct encodings. Union dispatches a ticket as JSON when its first non-whitespace byte is `{`. Ordinary Item tickets carry protobuf. [Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight.html)

## 2. Addressing and identity

A DACP origin is `dacp://host[:port]`. The default port is `8815`. A Dataset URI appends its published name and an Item URI appends its logical path, for example `dacp://node.example:8815/weather/observations.csv`. An Item path starts with `/` and is relative to the Dataset namespace. The root is the implicit folder `/`. Item path components MUST exclude empty components, `.`, `..`, backslash, and control characters. DACP URIs MUST exclude user information, query, and fragment. A client MUST use logical paths in descriptors and tickets. A storage filename or backend database key has no protocol meaning.

Clients MUST validate the server certificate chain and the endpoint name or IP address. Ordinary clients send an access token as Flight/gRPC metadata `authorization: Bearer <token>` for authorized operations. Public operations permit an absent token. Supplied invalid credentials fail even on public operations. Tokens MUST be kept out of URIs and Job definitions. [Authentication and authorization](security.md)

Union-to-member control uses mutual TLS and a node-issued service credential bound to the Union ID and its client certificate fingerprint. Peer result streams are bound to the precise execution, producer, output port and consumer certificate in the accepted plan. A ticket identifies a resource or stream and conveys no independent authority. [Union service credentials](union.md)

## 3. Datasets and Items

| Object | Public contract |
| --- | --- |
| Dataset | `name` is the service-local published key. `uri` is its public address. `description` is a JSON object serialized as a string within protobuf. Publishers supply a nonempty string `title` and a string `description` inside that object |
| Item | `path`, `kind` (`data` or `folder`), `format`, and the ordered `views` list describe a logical object. A view names a readable representation of that object |
| Optional Item metadata | Creation and modification times are Unix epoch milliseconds. Size is in bytes. Record count is exact when supplied. Absent values indicate unknown or inapplicable values. `arrow_schema`, when present, is a serialized Arrow IPC schema message |
| Directory | `datasets` is the published snapshot. `complete` and `unavailable_sources` indicate whether all sources contributed |

A Union maps the member identity and its native Dataset name to a persistent public name such as `ds-k7m2-9wqr`. Clients MUST use the Union's authority and published Dataset name on that Union. The public directory preserves the description string and omits internal member routing. Deleted public names are retired. Failure to observe a member temporarily does not retire its names. A partial directory MUST NOT be used as evidence that an omitted Dataset was deleted. [Union namespace and directory](union-proxy.md)

### 3.1 Discovery and metadata RPCs

In the following table `D` is the published Dataset name and `P` is a single logical Item path component in the Flight descriptor, even when it contains slash separators. All protobuf types are in `dacp.protocol`.

| Flight operation | Request | Successful response |
| --- | --- | --- |
| `DoAction` | `dacp.catalog`, empty body | One `Directory` protobuf result. Partial snapshots carry `complete=false` |
| `ListFlights` | Empty criteria expression | One `FlightInfo` per Dataset with `DataSet` protobuf in `app_metadata`. An incomplete directory fails with `UNAVAILABLE` |
| `GetFlightInfo` | `["datasets", D]` | `DataSet` in `app_metadata`, with the Dataset's Item listing |
| `GetFlightInfo` | `["datasets", D, "list", P]` | `DataSet` in `app_metadata`, with the direct children of folder `P`. Use `/` for root |
| `GetFlightInfo` | `["datasets", D, P]` | `Item` in `app_metadata`, a Flight schema, and an endpoint ticket for the first advertised view. Requires a readable view |
| `GetFlightInfo` | `["datasets", D, "count", P]` | `Item` in `app_metadata` with `record_count` when available. This operation requires content-read authorization |

Use the listing operations to discover markers for folders with no readable views. A client that needs a particular representation MUST inspect the advertised list and explicitly select that view in its Item ticket. The stream schema returned by `DoGet` describes the requested view and selection.

### 3.2 Dataset publication and caller capabilities

Catalogs, Item listings, and metadata are public over verified TLS. Each Dataset's description can include a `publication` object. Its policy applies to every Item and view, including reads initiated by scans, counts, previews, and remotely submitted Jobs.

| `publication.policy` | Ordinary remote content access |
| --- | --- |
| `public` | Anonymous access allowed |
| `private` | Access denied. This is the default when policy is absent |
| `embargoed` | Access denied before `public_at`, an ISO 8601 instant with offset. Anonymous access begins at that instant, according to the server clock |

Invalid publication settings fail closed. A reader or runner token does not override publication. The node trusts its authenticated Union service. A Union MUST enforce publication on the source Dataset for its ordinary callers before proxying reads or authorizing a Job source. Metadata-only inference is governed by inference permission. Inference that consumes content also requires content-read authorization. [Dataset publication](dataset-publication.md)

`DoAction("dacp.capabilities", empty)` returns one JSON object with `service` (`job_execute`, `job_cancel`, `result_stream`), `permissions` (`catalog_read`, `item_metadata`, `item_read`, `job_submit`), and resource and executor information. These are capability hints. Authorization, placement, operator resolution and capacity are evaluated for the actual request.

## 4. Reading Item content

Send `DoGet` with a serialized protobuf `Ticket`. Set `dataset` to `D`, `item` to `P`, and `view` to a supported advertised view. Attach at most one of `scan` and `selection_json`. The server validates the namespace, content policy and view before serving the stream. The response consists of Arrow schema information followed by Arrow batches. The client MUST observe successful Flight end-of-stream before treating a complete read as successful.

| View | Interpretation |
| --- | --- |
| `bytes` | Ordered binary chunks in a nullable Arrow Binary field named `data`. Concatenate chunk values in row and batch order. Chunk boundaries have no application meaning |
| `records` | Arrow record batches with the selected logical columns. Interpret them using the stream's Arrow schema |
| `items` | Structured stream of Item references. The Arrow UTF-8 columns are `uri`, `name`, `kind`, `format`, `views`, and `metadata`. `views` is a JSON array string or null when unknown. `metadata` is a JSON object string. Reading an Item reference's contents requires a separate authorized open |
| Plugin view | Arrow schema and batches defined by the view contract. The optional `selection_json` is a UTF-8 JSON object validated by that view. A client must understand the view's schema and selection rules to interpret data |

Registered structured views carry Arrow schema metadata keys `xstream.view`, `xstream.view.version` (currently `1`) and `xstream.descriptor` (a JSON object string). For `items` the descriptor can state `cardinality` as `one` or `many`. View selection and descriptor JSON are each limited to 1 MiB.

An Item's kind and its views are independent. For example, a ZIP root can be `kind=folder`, `format=zip` with an explicitly advertised `bytes` view returning the ZIP archive itself. Child paths expose the entries through their own views. A folder with an advertised `items` view can emit Item references. The client MUST NOT infer support for `records` from a folder's existence. `selection_json` applies to registered structured views. `bytes` and `records` reject it.

### 4.1 Records scans

A protobuf `Scan` applies only to `records`. It carries optional `predicate`, `projection`, and nonnegative `limit`. Execution order is filter, projection, then limit. Omitted projection selects all columns. A supplied projection MUST be nonempty, use unique case-sensitive column names, and determine the result column order. A limit of zero still returns the selected schema. An independent Item count describes the full Item.

| Predicate `op` | Fields |
| --- | --- |
| `and`, `or` | Two or more `children` |
| `not` | One child |
| `eq`, `ne`, `lt`, `le`, `gt`, `ge` | `column` and one typed literal in `values` |
| `in` | `column` and up to 10,000 typed literals |
| `is_null`, `is_not_null` | `column` |

A literal has `type` and text `value`. Supported type names are `integer`, `decimal`, `float`, `string`, `boolean`, `date`, `datetime`, and `timestamp`. The server binds values against the Arrow column type. Examples include `integer` with `"42"`, `boolean` with `"true"`, and `timestamp` with `"2026-12-21T08:00:00Z"`. Comparisons with null are unknown. Filters retain true rows under three-valued logic. The predicate decoder limits trees to 1,024 nodes and a depth value of 32 with the root at zero. Raw SQL is outside the scan wire format. [Records scans](records-scans.md)

## 5. Job submission and structure inference

A submitted XStream Job is YAML that defines an acyclic graph of steps. A Job contains `name` and 1 to 64 steps. Each step declares `id`, `operator` and an `inputs` map, which is empty on a source. References in `inputs` use `step[:port]` and default to port `result` when omitted. Each connected output port has one consumer. External data enters via `item_source@1.0` with `params.uri` and an optional `params.view`. A `context:/D/P` URI resolves against the receiving service's catalog. The client resolves Job variables before submission. Remote services accept publicly published versioned operators. Inline operators, local package references, and top-level operator definitions are rejected. The optional `client_sink@1.0` step selects output streams returned to the caller. It is unique within a Job and maps result labels to upstream outputs in its `inputs`. A top-level `outputs` property is outside the Job format. Job success does not publish a Dataset. [Job submission guide](jobs.md)

| Flight action | Request and response |
| --- | --- |
| `dacp.infer` | One JSON request with exactly `operator`, `inputs`, and `params`. `operator` is a public versioned reference. `inputs` maps names to stream descriptors and `params` is an object. The result contains an `outputs` map and a `diagnostics` array |
| `dacp.infer_job` | JSON object with one string `job_yaml` field. The result contains a `steps` map of per-step inference results and an `outputs` map of selected result descriptors |

Both inference actions require `job:execute` and bound each body to 1 MiB. A descriptor contains `representations` and `formats` string arrays, `certainty` (`known` or `unknown`), and optional `schema` (base64 Arrow IPC schema message), `structure` and `sample`. A known `records` descriptor carries its schema. Each diagnostic has `severity` (`warning` or `error`), `code`, and `message`. The current inference result does not fix the concrete representation of a variant port for future runs.

### 5.1 Standard Job exchange

Call `DoExchange` with a command descriptor carrying protobuf `OperatorRequest`, at most 1 MiB. Set the `job_yaml` case of its request oneof. Optional `execution_policy_yaml` carries UTF-8 YAML bytes. Set `retry_aware=true` only if the receiver can discard partial results and reset port state after a failed attempt. Clients MUST half-close their write side without uploading input batches for ordinary Jobs. Nodes and Union expose this exchange to callers with `job:execute`.

When a standalone node receives a Job with a nonempty execution-policy mapping, all its steps must target that node. Without such a mapping, explicit configured peer targets can be used through the node worker exchange. Reading a remote Item does not itself cause downstream steps to be pushed to that server. Union can choose placement across its members. Its clients MAY request placement with a logical `nd-xxxx-xxxx` ID obtained from protected action `dacp.nodes`. Public Union Jobs cannot use member network addresses for placement.

## 6. Execution stream encoding

Execution streams use a nullable Arrow Binary field `data`, with one non-null binary frame per batch. This envelope applies to Job exchanges, Union results, member output streams, and the worker exchange. The frame layout is:

```text
+----------------------+----------------------+----------------------+-----------------+
| header size (int32)  | payload size (int32) | UTF-8 JSON header    | payload bytes   |
+----------------------+----------------------+----------------------+-----------------+
```

Integers are signed big-endian. Header size is 1–65,536 bytes and payload size is 0–8,388,608 bytes. The header object carries `type` and `port`. Job-wide control frames use an empty port. Receivers MUST decode the envelope according to its declared lengths.

| `type` | Interpretation |
| --- | --- |
| `execution` | First control frame of a standard Job exchange, with `execution_id`. The identifier correlates observations with a run and does not indicate success |
| `start` | Opens a named port. Supplies `representation`, `format`, and optional `structure` and base64 Arrow IPC `schema`. The header can be accompanied by an Arrow IPC dictionary prelude |
| `data` | Data for an open port. `bytes` contains raw chunks. Arrow-based batch payloads use Arrow IPC. Interpret them according to the current port's representation and schema |
| `end` | Ends one port in the current attempt |
| `attempt_failed` | The current attempt failed and a retry is planned. Discard its provisional output, clear all open ports, and accept the next attempt's frames. Retry notices correlate attempt IDs and retry count |
| `complete` | Successful execution and result completion. This control frame MUST be followed by successful Flight end-of-stream |

Ports may be interleaved. A reader MUST keep separate per-port state, reject data before `start` or after `end`, and treat truncation, RPC failure and cancellation as unsuccessful. After an `attempt_failed` frame, any prior `end` from that attempt is also provisional. The asynchronous Union result API identifies the run by its ticket and does not need an initial `execution` frame. Closing a live result stream before success cancels execution. [Arrow IPC specification](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc) · [Execution policies](execution-policy.md)

## 7. Union public control and results

All entries below require an authenticated caller. Status, cancellation, events and results require `job:manage:self` and the submitting identity. Submit requires `job:execute`. Union control action bodies and responses and JSON tickets are UTF-8 JSON objects limited to 1 MiB.

| Request | Body or ticket | Response |
| --- | --- | --- |
| `DoAction dacp.union.submit` | `{"job_yaml":"…"}`, optional string `execution_policy_yaml` | One status object containing `job_id` and `state` |
| `DoAction dacp.union.job_status` | `{"job_id":"…"}` | One current status object |
| `DoAction dacp.union.cancel_job` | `{"job_id":"…"}` | One status object after cancellation request |
| `DoGet` events | `{"type":"dacp.union.events","job_id":"…","after":0}` | Arrow field `event` of nullable Binary type. Each batch contains one JSON event |
| `DoGet` results | `{"type":"dacp.union.results","job_id":"…"}`, optional boolean `retry_aware` | Execution frames from §6. The live result stream has one consumer |

Status can expose step states, attempt IDs, preparation and execution durations, and a structured `failure`. Terminal states are `succeeded`, `failed`, `cancelled`, and `expired`. Event sequences increase within a Job. Use the last observed `sequence` in `after` when reconnecting, or zero initially. A cursor older than the retained event window yields a `gap` event carrying a current `snapshot`. Replace local state with that snapshot and continue from the event sequence. Disconnecting the event stream alone does not cancel the Job. Job status and history cannot replay the live result stream.

## 8. Member exchange and completion

A Union resolves admitted Jobs to member subjobs. It prepares all participating environments before sending any start request. A member's `prepare` response can report `preparing` while it reserves slots, resolves operators and prepares the runtime. The Union waits for `prepared` on every participant. Member execution deadlines start at `start`. Union environment preparation has a separate deadline and is excluded from the Job execution budget. Client RPC deadlines are independent.

| Member action (prefix `dacp.union.`) | JSON request fields | Effect |
| --- | --- | --- |
| `membership`, `node_status` | `union_id` | Verify membership or report member status and capacity |
| `planning_profile` | `union_id`, `operators` | Return planning metadata for operator references |
| `prepare` | `job_yaml` | Submit a member subjob definition and return its status |
| `start`, `execution_status` | `execution_id` | Start a prepared attempt or read its current status |
| `cancel_execution` | `execution_id` | Cancel the attempt and await cleanup |
| `complete_execution` | `execution_id` | Authorize commit of staged Sink effects |
| `release_checkpoints` | `union_id`, `checkpoint_run_id` | Release the owning Union's checkpoints after associated work stops |

A member subjob is YAML with `name`, `union_id`, `execution_id`, and `steps`, plus applicable timeout, resources and checkpoint settings. Local edges use upstream output references. Cross-member edges carry `origin`, `producer_identity`, `task` (upstream step ID), and `port`. A producer declares the allowed certificate in `output_routes[port].consumer_identity`. The consumer retrieves frames with the JSON `DoGet` ticket `{"type":"dacp.union.output","execution_id":"…","task":"…","port":"…"}`. Member streams go directly from producer to consumer. Final results pass through the Union. Proxy hops are cycle checked and limited to eight. Full subjob routing and member configuration are defined in the [Union member contract](union.md).

A separate node worker exchange uses the `task_yaml` case of protobuf `OperatorRequest`. Its UTF-8 YAML fields are `id`, `operator`, `params`, `ports`, and `sources`, plus optional `parent_execution_id`, `title`, and `description`. It accepts authorized calls with public versioned operators and validates source provenance. Send all input `start` frames before any `data`. Each input sends `end` before the request stream closes. Job policy and retry-aware flags are excluded from worker requests.

```mermaid
sequenceDiagram
    participant C as Client
    participant U as Union
    participant A as Member A
    participant B as Member B
    rect rgb(219, 234, 254)
        Note over C,B: Submit and prepare
        C->>U: Submit Job
        U->>A: prepare
        U->>B: prepare
        A-->>U: prepared
        B-->>U: prepared
    end
    rect rgb(209, 250, 229)
        Note over C,B: Start and stream between members
        U->>A: start
        U->>B: start
        B->>A: DoGet upstream output
        A-->>B: Stream batches
    end
    rect rgb(237, 233, 254)
        Note over C,B: Stream provisional results
        C->>U: Open results
        B-->>U: Stream final output
        U-->>C: Provisional output
    end
    rect rgb(254, 243, 199)
        Note over C,B: Commit and confirm completion
        U->>A: complete_execution
        U->>B: complete_execution
        U-->>C: complete and successful Flight EOF
    end
```

## 9. Retry, status and lifecycle

Execution defaults to incremental streaming and zero automatic retries. The policy `max_retries` is bounded from 0 to 10. With retries enabled, clients MUST opt in to the failed-attempt contract. On a retryable failure the server stops the old attempt and discards staged Sink effects before attempting again. Explicit output checkpoints may be reused within the same execution when their producing work and stored results remain valid. Uncovered work is recomputed under the remaining execution budget.

Before successful completion, Union waits for participants to be ready to commit and final output streams to finish, then authorizes Sink commit. Automatic retry is forbidden after commit starts. Several Sink commits do not constitute a distributed atomic transaction. An operator or application that publishes external effects must account for uncertain outcomes. Server history can retain scripts and status. It does not recover a live result stream after restart. [Execution and checkpoint policy](execution-policy.md) · [Execution history](execution-history.md)

Use the Flight status as the primary transport outcome. Typical codes include `UNAUTHENTICATED` for invalid credentials, `UNAUTHORIZED` for a denied operation, `NOT_FOUND` for a missing resource, `INVALID_ARGUMENT` for malformed requests, and `UNAVAILABLE` for incomplete `ListFlights`. Duplicate Union result claims fail with `ALREADY_EXISTS`. Depending on the operation, unsuccessful execution can appear as a Flight failure or as a terminal Job status. A status snapshot listing completed steps, a last data batch or a port `end` cannot substitute for `complete` and successful Flight EOF. Clients SHOULD retain any returned request, Job, and execution identifiers for diagnosis.

## 10. Minimal interoperability example

The client connects to `dacp://node.example:8815` with verified TLS, calls `dacp.catalog`, and lists `["datasets", "weather", "list", "/"]`. For a public ZIP root advertising `bytes`, the client can issue an Item read with the following **protobuf text representation**. The actual ticket uses binary protobuf.

```text
dataset: "weather"
item: "/observations.zip"
view: "bytes"
```

To receive the same logical view through a Job, supply the following YAML in `OperatorRequest.job_yaml`. The Dataset, Item, and both public operators must be available to the target.

```yaml
name: retrieve-observations-zip
steps:
  - id: read_archive
    operator: item_source@1.0
    inputs: {}
    params:
      uri: context:/weather/observations.zip
      view: bytes
  - id: return_archive
    operator: client_sink@1.0
    inputs:
      archive: read_archive:result
```

The caller authenticates with a runner token, half-closes the write side, consumes the `archive` port, and publishes the resulting bytes only after `complete` and successful Flight EOF. For Union, use its published Dataset name in the context URI.

## 11. References and scope

- [DACP protobuf message definitions](https://github.com/rdcn-link/dacp-codex/blob/d68a4e518ce92b4ffa0008cbcabc54afbc480349/proto/dacp.proto)
- [Apache Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight.html) and [Arrow IPC](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc)
- BCP 14 requirement language. [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119) and [RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)
- The optional HTTPS S3 service has its own SigV4 exchange and shares Dataset publication policy. [S3-compatible access](s3-service.md)
- Operator repositories, read-only web dashboards, and server administration have separate interfaces. [Protocol overview](protocol.md) and [DACP technical reference](reference.md)
