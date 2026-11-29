# service-object-storage

A **server exposing a generic object-storage API** over a uniform gRPC contract,
backed by **S3 / GCS / Azure Blob / MinIO** with a built-in caching layer.

Clients speak only the gRPC API and **never link a cloud SDK**. All
platform-specificity, and every cross-cutting feature (caching first), lives in
this one server — written once, all backends compiled in.

> Design & rationale: [codefly-dev/service-object-storage#1](https://github.com/codefly-dev/service-object-storage/issues/1)

## Scoped sessions

The gateway holds one credential that reaches its whole bucket. A caller can
ask that a call **not** be made with it: the call names a `Scope` (a base, a
partition, a scope, and a mode), the gateway obtains from the store's own
issuer a short-lived credential whose grant is that scope's key prefix and
that mode, and makes the call with it. A key outside the scope is then refused
by the store, not by a check in the gateway or in the caller, so a bug or a
forged key above the gateway cannot leave the scope. The caller never holds
the bucket-wide credential, and never holds the scoped one either: it names a
scope and a key.

The unit is **(caller, base, partition, scope, mode)**. Partition and scope
are the two identifiers of the key convention in [`libs/go`](libs/go/README.md)
(a tenant and an installation, for a consumer that uses them so); the scope's
keys are everything under `<base>/<partition>/<scope>/`. Which record a caller
may see inside a scope is not a storage decision and is not made here.

Three modes, three separate sessions, each with its own grant:

| Mode | The store allows, under the scope's prefix | It refuses |
|---|---|---|
| `read` | get, stat, range, list | every write, copy and delete |
| `ingest` | put, multipart included | every read, stat, list, copy and delete, of its own writes too |
| `maintenance` | copy and delete, and the get, stat and list they need | anything across the scope's edge, in either direction |

The gateway does not decide which RPC a mode may call: it picks the session
and the store answers. `Scope` is a field of `StatRequest`, `GetRequest`,
`GetManyRequest`, `ListRequest`, `PutHeader`, `DeleteRequest`,
`DeleteManyRequest`, `CopyRequest` and `PresignRequest`. Keys are what they are
without one, relative to the gateway's bucket and prefix. A scope and a
[binding](#reading-a-callers-own-bucket-bound-calls) never travel together,
and the bound-read caps do not apply to a scoped call.

### Turning it on

Off by default: a gateway that is told nothing behaves exactly as before, and
refuses a call that names a scope rather than serve it with its own
credential.

| Var | Default | Notes |
|-----|---------|-------|
| `SOS_SCOPED_SESSIONS` | `off` | `off` \| `allow` (a call may name a scope; one that names none runs with the gateway's credential as before) \| `require` (a call on the configured bucket must name one; `Watch` and `Native` are refused, `Capabilities` and `Ready` still answer) |
| `SOS_SCOPED_GRANTS` | — | required unless `off`. JSON: `[{"base":"files","modes":["read","ingest","maintenance"],"partitions":["tenant-a"]}]`. One entry per base; `partitions` is optional |
| `SOS_SCOPED_SESSION_TTL` | `15m` | lifetime asked of the issuer, `15m` to `1h` |
| `SOS_SCOPED_SESSION_CACHE` | `1024` | most sessions held, `1` to `65536` |
| `SOS_SCOPED_PRESIGN` | `false` | allow a URL signed by a scope's session (the direct mode below) |
| `SOS_SCOPED_PRESIGN_MAX_EXPIRY` | `5m` | longest lifetime such a URL may be asked for, at most the session lifetime |

As a codefly service, the same switches are settings in `service.codefly.yaml`
(`scoped-sessions`, `scoped-grants`, `scoped-presign`); a local run delivers
them to the gateway, and a deployment refuses to render them.

`Capabilities` reports `scoped_sessions` (`off`, `allow`, `require`) and
`scoped_session_issuer` (`qualified`), so a consumer can fail at start instead
of on its first call.

### Who the caller is

The gateway authenticates one caller: the holder of its token, or in the
deployed profile whoever the network admits (see
[Authentication](#authentication)). `SOS_SCOPED_GRANTS` says what that caller
may ask for: which bases, in which modes, and optionally in which partitions.
A base, a mode or a partition outside the grant is refused
(`SCOPE_NOT_GRANTED`).

What the gateway **cannot** do today is verify that a partition or a scope
belongs to the request's end user: nothing it authenticates carries one. So
scoped sessions confine each call to the scope it *declares*. A forged or
mistaken **key** cannot leave that scope; a consumer that declares the wrong
**scope** gets a session for the scope it declared. Binding the declaration
to a signed per-request identity is the `sessions.Authorizer` seam and is not
built; `partitions` in a grant is the narrowing available now, for a gateway
that serves one tenant.

### How a consumer adopts it

With the Go library, one option at the composition root:

```go
store, err := objectstorage.NewStore(client, "files", binder, objectstorage.WithGatewaySessions())
```

Every call of that Store then names the partition and scope of the object it
addresses, and the mode of its verb: `Get`, `Head`, `List`, `ListScope` and
`PresignGet` read; `Put`, the upload half of `PutContent`, `PresignPut`,
`PresignPutTyped` and `PresignPost` ingest; `Delete`, `Copy` and the promotion
half of `PutContent` (the check for existing content, the copy into place, the
removal of the staged upload) are maintenance. The gateway needs
`SOS_SCOPED_SESSIONS=allow` or `require` and a grant of the Store's base in
the three modes (fewer if the consumer uses fewer). A copy between two scopes
is refused: one session is one scope.

Without the library, set `scope` on the request:

```go
client.Stat(ctx, &storagev1.StatRequest{Key: key, Scope: &storagev1.Scope{
	Base: "files", Partition: tenant, Scope: installation, Mode: storagev1.ScopeMode_SCOPE_MODE_READ,
}})
```

Adopt under `allow`, then move the gateway to `require` once nothing of the
consumer calls without a scope: under `require` the consumer has no
bucket-wide path left. What does not fit a scope stops working there and has
to be moved first: keys outside any base (a layout that predates the key
convention), `Watch`, and the library's cross-partition `Maintenance`, which
lists whole bases.

### Refusals

| Reason | Code | When |
|---|---|---|
| `SCOPED_SESSIONS_UNAVAILABLE` | `FAILED_PRECONDITION` | the gateway runs no scoped sessions, or not for presigning |
| `SCOPE_REQUIRED` | `PERMISSION_DENIED` | `require`, and the call named no scope |
| `SCOPE_INVALID` | `INVALID_ARGUMENT` | no mode, an identifier the key convention cannot write, or a scope beside a binding |
| `SCOPE_NOT_GRANTED` | `PERMISSION_DENIED` | the base, mode or partition is not in the caller's grant |
| `SCOPE_POLICY_TOO_LARGE` | `FAILED_PRECONDITION` | the scope's grant exceeds the store's limit on one session (2,048 bytes on MinIO and S3). Refused; no wider grant is issued in its place. Reachable only with identifiers near the convention's 240-byte cap under a long `SOS_PREFIX` |
| `SCOPE_ISSUER_UNAVAILABLE` | `UNAVAILABLE` | the issuer did not answer with a session |
| `CREDENTIAL_REJECTED`, metadata `scoped=true`, `mode`, `store_code` | `PERMISSION_DENIED` | **the store** refused the call under the scope's session: a key outside the scope, or a verb outside the mode. `store_code` is the store's own code (`AccessDenied`) |
| `PRESIGN_REFUSED` | `INVALID_ARGUMENT` | a presign outside its bounds (below) |

Every one of them is fail-closed: there is no path from a scoped call to the
gateway's own credential.

### Operating it

- **Lifetime.** A session lives `SOS_SCOPED_SESSION_TTL` (15 minutes, the
  shortest MinIO and S3 issue; the test suite shows MinIO refusing one
  minute). Nothing revokes one early.
- **Cache.** One session per (caller, base, partition, scope, mode), reused
  until one minute before it expires, then re-issued on the next call. A call
  already running keeps the session it started with, so a single call that
  outlives that last minute (a very large streamed object) can be cut off by
  the store. At most `SOS_SCOPED_SESSION_CACHE` sessions are held; past that
  the one nearest its expiry is dropped and simply issued again when needed.
  The cache is per replica and in memory.
- **Cost.** One issuer exchange per new session (a few milliseconds against a
  local MinIO), none per call after that.
- **The issuer is down.** Calls that need a new session fail `UNAVAILABLE`
  (`SCOPE_ISSUER_UNAVAILABLE`), each after at most 10 seconds; calls whose
  session is cached keep working until it expires. A failure is not cached:
  the next call asks again. Readiness does not report the issuer.
- **The issuing identity** is the gateway's own store credential (the MinIO
  root user locally). A session's permissions are the intersection of the
  inline policy and that identity's, so the policy can only narrow.

### The direct mode: presigned URLs

A URL signed by a scope's session is the one way bytes move without passing
through the gateway, and it is a capability nothing takes back before it
expires. It is its own opt-in (`SOS_SCOPED_PRESIGN=true`), and a scoped
`Presign` is refused unless all of these hold:

- one method: `GET` signed by the `read` session, `PUT` or `POST` by `ingest`;
- one object: the key parses, under the key convention, as an object of the
  declared scope. A prefix, a sibling scope's key and a key outside the base
  are refused. The store refuses the URL on any other path, the bucket's
  listing included: a URL lists nothing;
- a stated lifetime of at least one second and at most
  `SOS_SCOPED_PRESIGN_MAX_EXPIRY`. It is refused, not clamped, and the URL
  dies with its session whichever comes first.

Upload bounds, with or without a scope, are bound or refused, never dropped:

| Request | MinIO | S3, GCS, Azure, mem |
|---|---|---|
| `PUT` with `content_type` | signed into the URL; the upload must send exactly that header | `UNIMPLEMENTED` |
| `POST` with `content_length_max` (and optionally `content_length_min`, `content_type`) | a form upload whose policy the store checks; `form_fields` go before the file | `UNIMPLEMENTED` |
| `PUT` with a size bound | `PRESIGN_REFUSED`: a signed `PUT` cannot bound a size | same |

### What is verified, and on what

**Only MinIO is qualified.** The gateway refuses to start with
`SOS_SCOPED_SESSIONS` on any other backend, and the Builder refuses to render
it for a deployment, because the only way to serve a scoped call there would
be the bucket-wide credential.

| | MinIO | S3 | GCS | Azure |
|---|---|---|---|---|
| Issuer | STS `AssumeRole`, inline session policy. **Qualified** | not built | not built | not built |
| Scope to grant, rendered | `sessions.S3SessionPolicy` | same renderer; unit-tested as a document | `sessions.GCSAccessBoundary`; unit-tested as a document | `sessions.AzureUserDelegationSAS`; unit-tested as a description |
| Gateway accepts `SOS_SCOPED_SESSIONS` | yes | **refuses to start** | **refuses to start** | **refuses to start** |
| `read`: get, stat, range, list inside; refused outside | **verified** | unverified | unverified | unverified |
| `read` cannot put, copy, delete | **verified** | unverified | unverified | unverified |
| `ingest`: put and multipart inside; cannot read, list, delete, or write outside | **verified** | unverified | unverified | unverified |
| `maintenance`: copy, delete inside; refused across the edge | **verified** | unverified | unverified | unverified |
| Overlarge policy refused | **verified** | unit only | unit only | n/a |
| Re-issue before expiry; no session crosses callers or scopes | **verified** | n/a | n/a | n/a |
| Session refused by the store after its expiry | **verified** (opt-in test, a real 15-minute wait) | unverified | unverified | unverified |
| Scoped presign: one key, one method, lifetime, no list | **verified** | unverified | unverified | unverified |
| Upload type and size bounds | **verified** | not built | not built | not built |

"Verified" means `internal/integration/scoped_sessions_test.go` (tag
`integration`) against the pinned MinIO, with the real issuer, through the
gateway's scoped path. Each refusal is asserted as MinIO's: the exchange
between the gateway and MinIO is recorded, and a refused call must show a 403
from MinIO on a request signed by a session, never by the gateway's key.
Replacing the session with the gateway's own credential fails nine of the ten
tests (the tenth is the opt-in expiry wait).

Not verified, on MinIO either:

- The built gateway image and the agent's runtime: the tests run the server in
  process. The settings' delivery to the container is unit-tested, not run.
- `AssumeRole` from a MinIO user other than root.
- A versioned bucket: no mode grants a version-specific verb, and none was
  tried.
- Any load: the cache under many scopes, or the issuer under a burst.

What each remaining provider would be qualified with. Nothing below was run;
it is the narrowest mechanism each documents, as rendered by `internal/sessions`:

- **S3.** STS `AssumeRole` on a role that holds the bucket, with the same
  inline session policy: the session's permissions are the intersection of the
  role's and the policy's. 2,048 bytes of policy, 15 minutes to the role's
  maximum (1 hour when the gateway's own identity is itself a role). To
  qualify: a role the gateway's identity may assume, and this suite against
  it.
  [Session policies](https://docs.aws.amazon.com/IAM/latest/UserGuide/access_policies.html#policies_session),
  [AssumeRole](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html).
- **GCS.** A downscoped token under a Credential Access Boundary: one rule on
  the bucket whose condition holds `resource.name` to the scope's prefix and,
  for listing, the `objectListPrefix` API attribute, which confines a listing
  only inside a boundary. `objectViewer` for read, `objectCreator` for ingest
  (it cannot overwrite), `objectAdmin` for maintenance. Requires uniform
  bucket-level access; lives as long as the source token (about an hour).
  [Downscoping with Credential Access Boundaries](https://cloud.google.com/iam/docs/downscoping-short-lived-credentials).
  A keyless gateway cannot presign at all, scoped or not.
- **Azure.** A user-delegation SAS with `sr=d` on the scope's directory,
  `sdd` its depth, permissions `rl` / `cw` / `rcwdl`. `sr=d` needs a
  hierarchical namespace: on a flat account nothing narrower than a container
  is available and scoped sessions stay off. It also needs the gateway to
  authenticate with Microsoft Entra ID; today it holds the account's shared
  key, which cannot request a delegation key.
  [Create a user delegation SAS](https://learn.microsoft.com/en-us/rest/api/storageservices/create-user-delegation-sas).

The links are the providers' own pages; none was exercised from here.

## Caller-issued MinIO read sessions

The earlier, narrower form, kept for callers that hold a MinIO credential of
their own: the caller issues the session and passes it as a binding. It
confines reads only. [Scoped sessions](#scoped-sessions) supersede it for the
gateway's own bucket: there the gateway issues, and writes are covered.

Construct a Store with `WithReaderSessions` to use a scope-limited session for each Get, Head, List and ListScope. These methods use the bound gateway read limits, including its 5 MiB object limit. Credential issuance errors propagate to the caller. Writes and presigning continue to use the configured gateway client.

A trusted service can use the Go library's `miniosession.Issuer.Issue` with its verified caller binder and the requested scope. The issuer exchanges the service credential for a 15-minute STS session for that single scope. It grants read access even when the calling principal also has write privileges. Pass the resulting binding to Stat, Get, GetMany or List. MinIO checks the session policy on each operation.

Temporary S3 and MinIO credentials on a bound read carry the STS token in
`binding.credential.access_key.session_token` alongside the ID and secret.
The caller obtains these credentials. Every request uses that session until
the backend rejects it on expiry.

### What is proven, and what is not

Proven, on the pinned MinIO only, with the real issuer
(`internal/integration/minio_test.go`, tag `integration`):

- `TestMinIOIssuedSessionConfinesGatewayReads`: a session issued for one scope
  is refused `Stat` of another principal's object and of another scope.
- `TestMinIOIssuedSessionCannotLeaveADocumentsContentScope`: over a
  content-by-digest layout (a base, partition, scope, a Strict binding, the
  content slot, and a second copy of each object at `<partition>/blobs/<digest>`
  outside the base), a session issued for one scope reads and stats that
  scope's content by digest and lists its own slot. Through the gateway's bound
  reads it is refused `Stat`, `Get` and `List` in a sibling scope of the same
  partition (the same bytes there included), in another partition and at the
  keys outside the base; no parent prefix lists, and the content slot itself
  does not list for a Strict binding. Held by a client on MinIO itself it is
  refused `Put`, `Copy` (as source and as destination) and `Delete` everywhere,
  its own scope included, because an issued session is read-only.

Not proven:

- Any backend other than MinIO. No session is issued for S3, GCS or Azure and
  none of these tests ran against them.
- Any consumer's delivery path. A session confines whoever holds it; a
  consumer that reads or presigns with the gateway's own credential is not
  confined by one. The tests show the session's reach beside a consumer's
  route, not on it.
- Writes, copies, deletes and presigning with a caller-issued session: this
  issuer issues read sessions only. Gateway-issued sessions cover them.
- `AssumeRole` from a MinIO user other than root, and the session's lifetime
  bounds: the tests issue from the root credential for the fixed 900 seconds.

## Why

`service-s3` and `service-minio` were the same engine (MinIO) wearing two
incompatible connection contracts, and every app linked a cloud SDK and held
cloud credentials. This replaces both: the app talks to one gateway, and the
backend is a per-environment choice — **local/test always MinIO**, deployed
names the real backend. Because the app only ever speaks the uniform API, you
**test on MinIO and ship on S3**; the MinIO↔S3 gap is absorbed and tested once,
here, not in every app.

## The API (`codefly/storage/v1`)

The honest intersection across all four backends (the surface OpenDAL /
`gocloud.dev/blob` / Rust `object_store` converged on). Anything backend-specific
(ACLs, storage tiers, object-lock, leases, …) is reached only through `Native`.

| RPC | Purpose |
|-----|---------|
| `Stat` | object metadata (HEAD), conditional |
| `Get` | streaming read; range + conditional |
| `GetMany` | several objects in one streamed call, in request order, each at its listed ETag |
| `Put` | streaming write; multipart hidden in the backend; conditional (create-if-absent / CAS) |
| `Delete` / `DeleteMany` | delete; batch with per-key results |
| `List` | prefix + delimiter + opaque page token |
| `Copy` | server-side copy where supported |
| `Presign` | time-limited URL the client uses directly over plain HTTP (no cloud SDK) |
| `Watch` | stream of write events (Put/Delete) served by the replica the client is connected to |
| `Capabilities` | machine-readable feature set — introspect before calling |
| `Ready` | probe the backing store: is the bucket reachable with these credentials? |
| `Native` | escape hatch for backend-specific verbs |

Errors are normalized to gRPC status codes (`NotFound`, `AlreadyExists`,
`FailedPrecondition`, `Unimplemented`, …) so clients never parse an S3 XML code.

**Every refusal names its reason.** Beside the unchanged message, the status
carries a `google.rpc.ErrorInfo` in domain `object-storage.codefly.dev`. Act on
the reason, not the code, because one code covers refusals that need different
actions:

| Code | Reason | What it means, and what to do |
|------|--------|-------------------------------|
| `PERMISSION_DENIED` | `DESTINATION_REFUSED` | The guard refused the endpoint. Refuse the source. |
| `PERMISSION_DENIED` | `CREDENTIAL_REJECTED` | The store refused the credential. Re-authorise. |
| `RESOURCE_EXHAUSTED` | `STORE_THROTTLED` | The store throttled. Back off. Carries a `google.rpc.RetryInfo`: the store's `Retry-After` when it sent one, else 1 s; metadata `retry_delay_source` is `store` or `default`. |
| `RESOURCE_EXHAUSTED` | `OBJECT_TOO_LARGE` | Over the bound object cap (`max_bytes`). Skip the object. |
| `RESOURCE_EXHAUSTED` | `RESPONSE_TOO_LARGE` | A store response exceeded the bound (`max_bytes`). |
| `RESOURCE_EXHAUSTED` | `LISTING_TOO_LONG` | A page had more entries than asked for (`entries`, `max_entries`). |
| `RESOURCE_EXHAUSTED` | `WATCH_CONSUMER_BEHIND` | A Watch consumer fell behind. Reconcile, then re-watch. |
| `NOT_FOUND` | `OBJECT_NOT_FOUND` | The object does not exist. |
| `NOT_FOUND` | `BUCKET_NOT_FOUND` | The bucket or container does not exist. |
| `INVALID_ARGUMENT` | `BINDING_INVALID` | The binding is unusable as given: kind, bucket, endpoint, or credential. |
| `INVALID_ARGUMENT` | `TOO_MANY_ITEMS` | Too many `GetMany` items (`max_items`). |
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | Any other invalid request. |
| `UNAVAILABLE` | `OPERATION_DEADLINE` | A bound operation or `GetMany` ran out of time (`per_operation`, `per_get_many`). |
| `UNAVAILABLE` | `ENDPOINT_UNRESOLVED` | The endpoint's name did not resolve. |
| `UNAVAILABLE` | `STORE_UNAVAILABLE` | The store did not answer. |
| `ABORTED` | `BODY_SIZE_MISMATCH` | A `GetMany` body disagreed with its declared size (`declared_bytes`, `sent_bytes`). |
| `INTERNAL` | `LISTING_INCOMPLETE` | The store marked a page truncated without a continuation token. |
| `INTERNAL` | `INTERNAL` | Unclassified. |
| `FAILED_PRECONDITION`, `ALREADY_EXISTS`, `UNIMPLEMENTED` | `PRECONDITION_FAILED`, `ALREADY_EXISTS`, `UNSUPPORTED` | The conditional, create-if-absent and unsupported-operation refusals. |

`Stat`, `Get`, `GetMany`, `List` and `Capabilities` can also read a bucket the caller
names, with the caller's credential — see
[bound calls](#reading-a-callers-own-bucket-bound-calls).

## Reading a caller's own bucket (bound calls)

`Stat`, `Get`, `GetMany`, `List` and `Capabilities` take an optional `Binding`: kind
(`s3`, `minio`, `gcs`, `azure`), endpoint, region, bucket, prefix, and the
credential for that one call. A request that carries a binding runs against the
bucket it names and never touches the configured one; a request without one is
unchanged. It is how a host reads a tenant's own bucket — its datasource — over
every backend this gateway has, without a store client of its own.

```text
ListRequest { prefix: "", limit: 0,
  binding: { kind: "s3", endpoint: "https://s3.eu-west-1.amazonaws.com",
             region: "eu-west-1", bucket: "acme-docs", prefix: "kb/",
             credential: { access_key: { id: "AKIA…", secret: "…" } } } }
```

- **The binding is an argument, not a configuration.** The gateway opens a
  client for the call and closes it, and its connections, when the call
  returns. It does not store, log or return the credential. The caller
  decrypts the credential for the call, as it would for an in-process client.
- **Only the binding's credential is used.** Each kind takes one credential,
  set in `Credential`:

  | Kind | Credential | Notes |
  |------|------------|-------|
  | `s3`, `minio` | `access_key` { `id`, `secret` } | access key id and secret access key; SigV4, path-style |
  | `azure` | `access_key` { `id`, `secret` } | storage account name and shared account key |
  | `gcs` | `service_account_key` | a Google service-account JSON key, type `service_account` only. An external-account key is refused, because it names a local file or command as its token source. |
  | `gcs` | `access_token` | a short-lived OAuth2 access token, for organisations that forbid service-account keys (`constraints/iam.disableServiceAccountKeyCreation`). The caller mints it outside the gateway, for example `gcloud auth print-access-token --impersonate-service-account=…` (1-hour lifetime). The gateway sends it as the bearer for that one call, as is: no refresh and no exchange. An expired or revoked token gets the store's own 401 back as `PERMISSION_DENIED`. |

  A missing credential is `INVALID_ARGUMENT` and nothing is dialed. The call
  never falls back to the gateway's own identity (AWS default chain, ADC,
  `DefaultAzureCredential`), which would lend the caller the gateway's grants.
- **No credential leaves in what the gateway emits.** A store may echo what it
  was sent, so:
  - Every bound error message has the binding's credentials scrubbed, and so
    is every `Authorization` value the call put on the wire, including a token
    minted from a service-account key.
  - The bound client removes those values from every response header and from
    error bodies, before the SDK parses or logs them. This matters because
    `GOOGLE_SDK_GO_LOGGING_LEVEL=debug` writes response headers and error
    bodies to stderr, and the storage SDK ignores a logger passed to it.
  - `secret`, `service_account_key` and `access_token` are marked
    `debug_redact`, but protobuf-go does not implement that option: `String()`,
    prototext and protojson print the field. The gateway never formats a
    request, so the error policy above is the protection, not the
    annotation.
- **The public-destination guard.** A binding's endpoint is supplied by the
  caller, so it is an egress the gateway must not let reach its own network.
  Every dial a bound call makes, including the token exchange of a GCS key, is
  judged against the concrete IP being connected to. That covers the first
  request and every redirect, so neither DNS rebinding nor a redirect gets
  past it. Any address outside the public internet is refused: loopback,
  RFC 1918, link-local (cloud metadata included), CGNAT, documentation,
  benchmarking, reserved, NAT64, 6to4 and Teredo, read from the IANA
  special-purpose registries. The client never uses a proxy. A named endpoint
  is also resolved and judged before the first dial, so the refusal is
  immediate and names it:
  `PERMISSION_DENIED: binding endpoint "localhost": destination is not a public address`.
  The endpoint must be a bare `http(s)` origin with no path, query or userinfo.
  If it is empty, the kind's public service is used. S3-style stores are
  addressed path-style.
- **Caps.** A bound `Get` streams at most 5 MiB per object; a larger object is
  refused with `RESOURCE_EXHAUSTED`, and so is a store that sends more than the
  size it declared. A bound `List` returns at most 1,000 objects per page, and
  a zero or larger `limit` is clamped to that; page with `next_page_token` for
  more. `Capabilities` with the same binding reports both caps
  (`max_object_bytes`, `max_list_limit`), the bound kind and whether it has
  `versions`. It reports only the read surface, because a bound call cannot
  write or presign.
- **Prefix.** Keys are relative to the binding's `prefix`, which is a
  **literal key prefix**, used exactly as written: `/reports/` lists keys
  beginning `/reports/`, `/` is not the whole bucket, and `reports` also
  matches `reports-2024/…`. `SOS_PREFIX` normalizes the gateway's own prefix;
  a bound read's scope is never rewritten, because its result can authorize
  deletions.
- **Complete listings only.** A bound `List` never answers an incomplete
  listing as complete:
  - A page the store marks truncated without a continuation token fails the
    call, saying the listing is incomplete.
  - So does a page with more entries than it asked for.
  - An empty `next_page_token` on a successful page means the listing is
    complete.
- **Bounds.**
  - Every response a store sends a bound call is bounded to 5 MiB; a longer
    one, a listing included, fails with `RESOURCE_EXHAUSTED`.
  - Each bound operation (a `List`, `Stat`, `Get`, `Capabilities`, or each
    `GetMany` item) must complete within 30 seconds, body included. A whole
    `GetMany` must complete within 10 minutes, however many items it carries.
    Either failing is `UNAVAILABLE`.
  - Both deadlines start before the endpoint is qualified, so its DNS
    resolution is inside them. A store that sends headers and then stalls
    cannot hold the caller.
- **Batched reads.** `GetMany` takes up to `max_get_many_items` (1,000) keys,
  each with the ETag the caller listed as `if_match`, and streams them in
  request order in one call. Each item gets a header with its `index` and an
  outcome, followed by data chunks totalling exactly `info.size` when the
  outcome is `OK`.
  - The size is enforced. A body that runs longer or ends shorter than the
    size its header declared ends the stream with `ABORTED`.
  - A store that sends no length has the object read, within the 5 MiB cap,
    to learn its size before the header is sent.
  - A GCS read is pinned to the generation its metadata observed, so a
    replacement in between is `CHANGED`, never new bytes under the old ETag.
  - When a stream ends with an error, the item it was in is incomplete:
    discard it.
  - `CHANGED` means the ETag no longer matches, `NOT_FOUND` means the key is
    gone, and `TOO_LARGE` means the object is over the bound cap. None of
    these is followed by data.
  - Any failure that isn't about one item (refused credential, unreachable
    store, guard refusal) ends the stream with its status. A **missing bucket
    or container** is one of those: it ends the stream with `NOT_FOUND`, never
    a `NOT_FOUND` outcome per item, which would read as every object deleted.
    A bound `List` of a missing bucket fails with `NOT_FOUND` on every kind.
  - A bound batch opens one guarded client for all its items. It also works
    without a binding, against the configured bucket.

### The guard's one exception: composed dependencies

A binding may name a non-public endpoint in exactly one case: it is the
endpoint of a service this gateway's service declares as a
`service-dependency`, as codefly resolved it. The agent's Runtime reads the
dependency network mappings codefly hands it, takes each one's container
address (the gateway runs in a container), and delivers them to the gateway as
`SOS_COMPOSED_ENDPOINTS` (`host:port`, comma-separated). The admission is exact:

- the binding's endpoint must match a composed endpoint by host **and** port —
  the same address under another name, or another port on the same host, is
  refused;
- the exception holds only while the call talks to that authority: a redirect
  or a token request to any other name is judged by the public-only rule,
  even one that resolves to the very same address and port;
- within it, the gateway dials only the addresses that name resolved to, on
  that port;
- a composed endpoint is a name, as codefly's mappings are: an address literal
  is refused, and a name resolving to a link-local (the cloud metadata
  service), multicast or unspecified address is never admitted;
- every other loopback, private, link-local or reserved destination is refused
  as before, and a public endpoint is admitted as before.

There is no switch that widens this: no "allow private" setting, no flag that
disables the guard, no local-versus-hosted mode. A service with no dependency
admits nothing beyond the public internet, and that is every environment's rule
— a deployed gateway is given no composed endpoints today, so it binds only
public stores.

`SOS_COMPOSED_ENDPOINTS` is the Runtime's output. The gateway reads it from its
environment, so whoever launches the gateway process can set it, exactly as
they can set `SOS_ENDPOINT` or the backend's credentials. The guard protects
the cell from callers' bindings, not from the gateway's launcher. What the
variable cannot do, whoever sets it, is admit an address literal, the metadata
service, or any authority other than the exact names it lists.

The MinIO a local run starts as this gateway's own backend is not a dependency
and stays unbindable.

### A tenant store for a local proof: this service itself

A local proof of a bound read needs no other agent. Its store is a **second
object-storage service** with no backend set, which runs its own MinIO. It
offers that MinIO to the services that depend on it when it declares a
`minio` endpoint:

```yaml
# services/tenant/service.codefly.yaml
endpoints:
    - name: grpc
    - name: minio
      api: tcp
      visibility: internal

# services/<reader>/service.codefly.yaml (the object-storage service that binds it)
service-dependencies:
    - name: tenant
      kind: runtime
      endpoints:
        - name: grpc
          api: grpc
        - name: minio
          api: tcp
```

- **Port and reach.** On a local run, the tenant's MinIO is published on the
  port codefly allocated to `minio`. The reader's mapping therefore names the
  store itself, and its gateway admits exactly that address as a composed
  endpoint. The port is published on all interfaces, as the gateway's is, so a
  container can reach it through `host.docker.internal`. The per-run root key
  guards it.
- **What a dependent receives.** The tenant's `object-storage` configuration
  group adds:
  - `minio_endpoint`: the http origin, for the dependent's access view.
  - `minio_access_key`.
  - `minio_secret_key`: the per-run root key of this throwaway store, marked
    secret. It grants nothing a dependent's gateway `token` does not already
    grant on the same store.
- **The binding** is `kind: "minio"`, with `endpoint` set to `minio_endpoint`
  as the reader's gateway reaches it.
- **Without the endpoint** the MinIO stays private, exactly as before.
- **Refusals.**
  - Declaring `minio` with a backend that runs no local MinIO fails at init.
  - The Builder refuses to deploy a service that declares it, because a
    deployment starts no MinIO.

## Byte path

- **Small objects** are proxied through the gateway.
- **Large objects** use `Presign` — the client transfers directly to/from the
  backend over plain HTTP (still no cloud SDK). Presign is GET-biased: writes
  should route through `Put` so they produce a `Watch` event.

## Watch

`Watch` streams a change hint for every `Put`/`Delete` that completes through
the gateway, scoped by key prefix. Delivery is **per replica**: a stream carries
the writes served by the replica the client is connected to, never writes served
by other replicas or made to the bucket directly. It is a hint stream, not a
log — a consumer reconciles against `List` periodically and after a
`RESOURCE_EXHAUSTED` drop (see the `WriteEvent` contract in the proto). A
consumer that needs every write to the bucket across replicas subscribes to the
backing store's event notifications (S3/MinIO bucket notifications, GCS Pub/Sub
notifications, Azure Event Grid) instead.

## Configuration (env)

| Var | Default | Notes |
|-----|---------|-------|
| `SOS_LISTEN` | `:9464` | gRPC listen address |
| `SOS_AUTH_TOKEN` | — | shared secret every caller must present (see [Authentication](#authentication)) |
| `SOS_ALLOW_ANONYMOUS` | `false` | accept unauthenticated callers; required when `SOS_AUTH_TOKEN` is unset |
| `SOS_BACKEND` | `minio` | `minio` \| `s3` \| `gcs` \| `azure` \| `mem` |
| `SOS_BUCKET` | — | required (container for Azure) |
| `SOS_PREFIX` | — | confine the gateway to one key prefix inside the bucket; keys are relative to it |
| `SOS_REGION` | `us-east-1` | |
| `SOS_ENDPOINT` | — | MinIO / S3-compatible / Azurite endpoint; **required** for `minio` |
| `SOS_ACCESS_KEY` / `SOS_SECRET_KEY` | — | S3 / MinIO credentials |
| `SOS_GCS_CREDENTIALS_FILE` | — | path **inside the container** to a GCS service-account JSON (else ADC) |
| `SOS_AZURE_ACCOUNT` / `SOS_AZURE_KEY` | — | Azure account + shared key |
| `SOS_PROBE_STRATEGY` | `list` | readiness probe: `list` \| `stat` |
| `SOS_PROBE_KEY` | — | required for `stat`; the object headed (need not exist) |
| `SOS_PROBE_INTERVAL` | `10s` | how often readiness is re-probed |
| `SOS_PROBE_TIMEOUT` | `5s` | per-probe deadline |
| `SOS_PRESIGN_MAX_EXPIRY` | backend maximum (7 days) | caps the lifetime of a presigned URL |
| `SOS_SCOPED_*` | off | scoped sessions: see [Turning it on](#turning-it-on) |
| `SOS_COMPOSED_ENDPOINTS` | — | written by the agent's Runtime, not an operator: the composed dependencies a binding may name although not public (see [the guard's exception](#the-guards-one-exception-composed-dependencies)) |

## Readiness

`Capabilities` is **static feature introspection**: it answers from a table
keyed by backend kind and configuration, reaches no network, and therefore
succeeds against a gateway whose store is unreachable or whose credentials are
refused. Readiness is a separate, live question, answered by a **non-mutating
probe** of the configured bucket/container:

| Strategy | Verb | Requires | Notes |
|----------|------|----------|-------|
| `list` (default) | list one key | list permission on the bucket | detects a missing bucket AND refused credentials |
| `stat` | HEAD `SOS_PROBE_KEY` | read permission on one key | least-privilege fallback; attests reachability only — see below |

A probe never creates or deletes anything, and its failure is normalized to a
cause the operator can act on: `Unavailable` (endpoint unreachable), `NotFound`
(missing bucket/container), `PermissionDenied` (credentials refused).

**`stat` is deliberately the weaker strategy.** It answers over HTTP HEAD, which
carries no error body, so the only thing it can attest is that the endpoint
answered and authenticated the request. Two consequences you must not design
around:

- It does **not** detect a missing bucket/container. A HEAD for an absent key
  and a HEAD against a bucket that does not exist are the same bare 404 on S3,
  MinIO and GCS alike.
- It does **not** detect revoked credentials. S3-compatible stores answer `403`
  rather than `404` for a key that merely does not exist when the caller lacks
  list permission — the exact grant `stat` exists to serve — so `stat` must
  treat `403` as access, and a genuinely revoked grant reads the same way.

Use `list` wherever the grant allows it: it is the only strategy that detects
either condition. Reach for `stat` only when the credentials carry no list
permission at all, and accept that readiness then means "the store answered",
not "the store will serve reads".

Two surfaces expose this:

One background probe every `SOS_PROBE_INTERVAL` (bounded by
`SOS_PROBE_TIMEOUT`) feeds both surfaces, so they never disagree and neither
adds load of its own:

- **`Ready` RPC** — reports `ready`, the normalized `code`, the backend
  `detail`, and `checked_at_unix_ms` so a caller can judge freshness. It answers
  from the latest background probe rather than probing per call: probing per
  call made it an unpaced amplifier onto the cloud API, where a client in a loop
  becomes one LIST per request and the resulting throttling degrades real
  traffic. The agent's `Start` waits on this before reporting the service up.
- **gRPC health service** (`grpc.health.v1`) — the same probe publishes the
  serving status of `codefly.storage.v1.ObjectStorage`.

**Which Kubernetes probe checks what, and why.** The **startup** probe checks
`codefly.storage.v1.ObjectStorage`, so a replica must prove real access to the
bucket before it joins rotation — a bad bucket or credential stalls the rollout
while the previous pods keep serving. **Readiness and liveness check the overall
(`""`) service**, which stays `SERVING` while the process serves.

Readiness deliberately does *not* follow the backend probe. Every replica shares
one bucket and one credential set, so a cloud outage, a deleted bucket or a
revoked grant fails all of them within a single interval; draining on that
empties the Service's endpoint list and converts a degraded gateway — one that
can still serve presigned URLs — into an unreachable one.
Access lost after startup is reported per request as `UNAVAILABLE`, which tells
a client more than a connection failure does, and liveness stays put so nothing
is restarted over it.

Cloud backends are qualified per provider: MinIO permissions do not imply S3,
GCS, or Azure parity, so the grant each strategy needs must be verified against
the real backend before a deployment relies on it.

## Durable local MinIO

Local MinIO uses an explicitly owned data directory that survives container
replacement, with custody checks before recreation. A new store initializes
on its first run with no opt-in when its custody directory is absent or empty —
there is nothing on disk to lose, which is also what a CI run in a throwaway
Codefly home sees. A directory that holds anything but has no custody record, a
live MinIO container without one, and existing anonymous-volume stores fail
closed and require recovery. `SOS_LOCAL_MINIO_INITIALIZE` is no longer read.
See [local custody and retained-volume recovery](docs/local-minio-recovery.md)
for ownership, paths, lifecycle behavior and recovery instructions.

Both local MinIO and gateway containers bind the loaded parent service through
Core's `DockerEnvironment.WithServiceIdentity`. Their `codefly.service` label
records the exact module/service, independently of their `-minio` and `-gateway`
names. The CLI reads Core's shared attribution parser in addition to its scope,
name and port checks. A conflicting present parent label refuses adoption or
replacement before runtime configuration drift can remove a container.

`Stop` keeps the containers available; a new runtime instance may replace them
to rotate credentials while the owned MinIO data survives. Containers created
by older agents have no parent label and remain unproven to the CLI's suffixed
container check. Installing a new CLI does not relabel them; recovery follows
the explicit retained-volume procedure above, without broad cleanup.

## Authentication

The gateway holds the backend credentials and exposes bucket-wide read, write,
delete, presign and subscribe. Anyone who can reach its port can use all of it,
so **the gateway refuses to start on an unauthenticated listener** unless the
operator says otherwise: `SOS_AUTH_TOKEN` must be set, or `SOS_ALLOW_ANONYMOUS`
must be `true`.

With `SOS_AUTH_TOKEN` set, every RPC — unary and streaming, `Capabilities`
included — must carry the secret as the `x-codefly-token` gRPC metadata header,
the same key the codefly host already uses to authenticate agent plugins.
Anything else is rejected with `UNAUTHENTICATED` before it reaches a backend.
Core's `callertoken` package compares the token in constant time.
Only the exact `/grpc.health.v1.Health/Check` and
`/grpc.health.v1.Health/Watch` RPCs are exempt; `Health/List` requires a token.
Generated tokens are 64 lowercase hex characters (32 random bytes).
Operator-provided tokens retain their configured value. The same generator
supplies local MinIO passwords and custody identifiers.

An empty token passed to a core interceptor fails closed. The gateway installs
interceptors only when `SOS_AUTH_TOKEN` is nonempty: the explicit anonymous
profile continues to install none. Core's `CheckListener` preserves the refusal
of both or neither auth settings; its errors name the configuration and exposure,
while deployment and migration guidance lives here.

Which layer enforces caller identity, per profile:

| Profile | Enforced by | How the token is delivered |
|---------|-------------|----------------------------|
| Local (`codefly run`, tests) | **The gateway.** The agent generates a fresh token every run. | The `object-storage` configuration group, as a `secret`-marked `token` value beside `endpoint` and `connection`. |
| Deployed (Kubernetes) | **The cluster** — NetworkPolicy plus service-mesh mTLS in front of the ClusterIP. The manifest sets `SOS_ALLOW_ANONYMOUS=true` explicitly and says so in a comment. | Not delivered, and gateway-enforced auth is **not available** in this profile. Configuring `SOS_AUTH_TOKEN` for a deployment is rejected by the Builder rather than rendered, because the manifest carries no secret values and consumers would receive no credential. |

The token never appears in the endpoint or connection string, in the startup
log, in the rendered manifest, or in an image layer.

**Migrating an existing deployment.** A gateway that used to start with no
authentication now needs one explicit choice. Set `SOS_AUTH_TOKEN` and have
consumers send the header, or set `SOS_ALLOW_ANONYMOUS=true` to keep the old
behavior and record that some other layer is doing the enforcing. Setting both
is rejected: it is the shape a half-finished migration takes, and picking either
one silently would leave you believing the other is in force. Randomized MinIO
credentials do not satisfy the check — they protect the MinIO port, not this one.

**Turning on gateway-enforced auth for a deployment** is not a configuration
change you can make today, and the Builder says so rather than emitting a broken
manifest. It needs two things that do not exist yet: the Secret channel that
carries a value into the pod's environment (the same one `SOS_SECRET_KEY` and
`SOS_AZURE_KEY` wait on), *and* delivery of that same secret to every consumer's
`object-storage` configuration. Wiring only the first would start a gateway
enforcing a credential none of its consumers hold.

**Limitation.** The token authenticates the caller but the local profile carries
it over plaintext gRPC, so a passive on-path observer on the host's network
could capture it. It is regenerated every run, which bounds the window and
revokes tokens from earlier runs — note that this is the *only* rotation there
is: there is no way to replace a live token in place, so rotating means
restarting the gateway and re-reading configuration in every consumer. A new
token also changes the gateway container's environment, so each run recreates
that container rather than reattaching to the previous one; that is the cost of
the revocation property, not an accident. TLS/mTLS for the local topology is not
implemented here — see
[#3](https://github.com/codefly-dev/service-object-storage/issues/3) for the
general authentication design.

## Running as a codefly service

This repo ships a **codefly service agent** (`codefly.dev/object-storage`) so the
gateway runs as a first-class codefly service — the way `codefly.dev/postgres`
does. A consumer declares it as a `service-dependency` and dials
the `codefly/storage/v1` gRPC endpoint; it never links a cloud SDK.

- **Local / test**: the agent's Runtime starts a **MinIO** container with persistent
  custody (explicit bootstrap creates the initial bucket), and runs the gateway container (`SOS_BACKEND=minio`) pointed at it —
  "test on MinIO, ship on S3", decided by config. The two containers share a
  Docker network of their own (`codefly-<service>-network`, scoped to the
  workspace like the containers, removed with them), and the gateway dials MinIO
  there as `http://minio:9000` — never through a published port and
  `host.docker.internal`, which a rootless daemon or a host firewall can refuse.
  MinIO's published port is bound to 127.0.0.1 for the agent alone; the gateway
  publishes on all interfaces so a consumer container reaches it over the Docker
  host bridge on Linux. Each is protected by a per-run credential rather than by
  the binding — a random MinIO root password, and the gateway token described
  above. Because presigning is computed by the gateway against the endpoint it
  dials, a locally presigned URL names `minio:9000`: only a container on the
  service network can fetch it. Creating the bucket proves nothing about the
  gateway: the agent reaches MinIO on localhost with the root credentials, the
  gateway reaches it over the service network with its own, so `Start` still
  waits on the gateway's `Ready` probe.
  The agent probes over the **native** network view, since it is a host process
  even when the service it started runs in a container.
- **Deployed**: the Builder emits a Kubernetes Deployment running the gateway
  image against the configured cloud backend (`SOS_BACKEND` = `s3` | `gcs` |
  `azure`, defaulting to `s3` when the environment names none). `SOS_BUCKET`,
  `SOS_PREFIX`, `SOS_REGION`, `SOS_ENDPOINT` and the backend are read from the
  deployment configuration (the `object-storage` group), overriding the service
  spec. The container also declares `CODEFLY__SERVICE=<service name>`, so an
  environment's service configuration bound by the CLI after the render replaces
  those `SOS_*` literals by name — the usual way a cell selects its store over a
  spec still on the local default (`backend: minio`). A deployment never starts
  MinIO, so a gateway left on `minio` without `SOS_ENDPOINT` **refuses to start**
  naming the missing variable and the remedy (the render cannot refuse it: the
  binding it would need to see happens afterwards). The Service publishes the
  in-cluster port core allocated to the gRPC endpoint (falling back to 9464) and
  forwards it to the container's 9464. The pod runs under its own Kubernetes ServiceAccount, named after the service
  and rendered in the target namespace (never the namespace `default`), so a
  keyless store can grant exactly this workload — on GKE the bucket IAM member
  `serviceAccount:<project>.svc.id.goog[<namespace>/<service name>]`. GCS
  defaults to keyless auth (Application Default Credentials / Workload Identity);
  a `SOS_GCS_CREDENTIALS_FILE` configured for a deployment is **rejected by the
  Builder**, not rendered: nothing here mounts a service-account key, so emitting
  the path would name a file the pod does not have (see the deployed key-file
  rule below). Azure reads its
  (non-sensitive) account name from `SOS_AZURE_ACCOUNT`, emitted into the
  manifest when the backend is `azure`. (Note: sensitive credential values —
  `SOS_SECRET_KEY`, `SOS_AZURE_KEY` — are not yet wired into the emitted Secret;
  see the credential-delivery follow-up.)

### Cloud credentials in a local run

`SOS_GCS_CREDENTIALS_FILE` is a local-profile setting. The gateway always runs
in a container and only ever reads a container path, which is why the two
profiles treat a configured value differently:

- **Deployed**, the value is **rejected rather than rendered**. Nothing in this
  repo mounts a service-account key, so a path emitted into the manifest would
  name a file the pod does not have; `Builder.Deploy` fails the deploy with an
  actionable message instead. Deployed GCS authenticates keylessly — Workload
  Identity on GKE. Off GKE (EKS, AKS, on-prem) there is no Workload Identity and
  no metadata server: mount the key from an overlay this agent does not own and
  patch `SOS_GCS_CREDENTIALS_FILE` onto the container there.
- **Locally**, the value is a path on your machine, absolute or relative to the
  service directory (never to whatever directory the agent happens to run from).
  The Runtime validates it, copies it into an invocation-owned directory under
  `$CODEFLY_HOME`, mounts *that file only* at
  `/codefly/credentials/gcs-service-account.json`, and sets
  `SOS_GCS_CREDENTIALS_FILE` to that container path. The copy is mode `0444` in a
  `0700` directory, and the gateway container is pinned to the unprivileged user
  `65532:65532`: it can read the copy and — owning neither it nor root — cannot
  write to it, and your own key file is never exposed to the container.
  `codefly destroy` removes the copy, and so does a run that fails part-way.

  The copy is named after a digest of the key, so rotating it on the host —
  including an atomic replace — changes the mount and the gateway container is
  recreated on the next run rather than continuing to serve the superseded key.

Two local modes are deliberately **not** supported, and fail or stay unavailable
rather than half-working:

- **GCS without a key file.** The container inherits no host identity, so
  Application Default Credentials and Workload Identity are deployment-only.
  A local `gcs` run without `SOS_GCS_CREDENTIALS_FILE` fails at `Init` telling
  you to set one.
- **Azure.** `SOS_AZURE_ACCOUNT` is forwarded (it is a public name, not a
  credential), but the shared key has no local delivery path yet, so a local
  `azure` run leaves the gateway unable to authenticate *to Azure Blob storage*
  — distinct from the caller-facing token above, which is always enforced. Use
  the MinIO default or `s3`/`gcs` locally.

S3 and MinIO take their credentials as `SOS_ACCESS_KEY` / `SOS_SECRET_KEY`, which
are values rather than paths and need no host-versus-container distinction.

The agent files live at the repo root (`agent.codefly.yaml`, `main.go`,
`runtime.go`, `builder.go`, `templates/`); the gateway itself is unchanged and
still builds from `cmd/service-object-storage` (see `Dockerfile`). The agent
binary is the release asset that makes `codefly.dev/object-storage` resolvable;
the gateway ships as the `ghcr.io/codefly-dev/service-object-storage` image.

The agent runs that image by digest, not by tag: `gateway-image.json` records
the digest and the agent pins it, so the container a release runs — and reports
evidence for — is the one that was built for it rather than whatever the tag
serves now. The digest only exists once the image is built, so the image is
published ahead of the release tag by `publish-gateway-image.yml`, with the
upcoming stable version.

That workflow builds nothing itself. It is a job in this repository holding
`packages: write`, whose one substantive step is core's
`.github/actions/publish-service-image`, pinned by commit SHA. The split is
GHCR's: it authorizes the repository that *defines* the job, so a job defined
in core could not write this repository's package — which is why core ships a
composite action to call rather than a reusable workflow to delegate to. The
build recipe, the version check, the digest and the lock are therefore one
implementation shared with every codefly service gateway, while the credential
and the dispatch stay here.

Before it logs in or builds, the action refuses anything but a
`workflow_dispatch`, a commit not reachable from this repository's own remote
default branch, a `HEAD` that is not the triggering commit, and a build context
that is not the clean committed tree — any modified, staged, untracked or
ignored file. Its checkout is the caller's: the triggering commit with no `ref`
override, full history, and `persist-credentials: false`, since a persisted
credential would otherwise reach the Docker build context.

It pushes by digest with no tag, stamps
`org.opencontainers.image.version` on every platform, and uploads the two-field
lock as the artifact `gateway-image.json-<version>`. Adopt that artifact as
`gateway-image.json` in a reviewed PR before the coordinator runs
`codefly publish`; never hand-tag. `release.yml` creates the `:<version>` and
`:latest` image tags from that digest and refuses one that was not built for the
version being released. Before publishing those tags, the release workflow runs
a Put/Get round trip against the locked image using the agent's client. To run
the same check on the lock update before release:

```sh
env -u SOS_GATEWAY_IMAGE go test -tags e2e -run '^TestRuntimeEndToEndPutGet$' -count=1 -timeout 5m .
```

Core's `resources.ParseImageLock` reads the gateway lock. It requires exactly
`ghcr.io/codefly-dev/service-object-storage` and `sha256:` followed by 64
lowercase hexadecimal characters, refuses unknown fields (including `tag`) and
trailing JSON documents, and reports an empty digest as `ErrImageUnpublished`.
MinIO retains its separate source/release/revision lock schema and uses core's
same lowercase SHA-256 validation.

## Supply chain evidence

`Builder.SBOM` answers both scopes of the shared Codefly SBOM contract.

- **Source scope** — the default, and what an unspecified scope means — returns
  the package inventory this agent has always produced.
- **Image scope** returns CycloneDX evidence bound to the immutable digest and
  platform of each image the service ships. A caller that already resolved the
  images passes them as subjects; an empty subject list asks the agent to
  enumerate its own.

The gateway is the only image this service ships, and it is published for
`linux/amd64` and `linux/arm64`. Each platform is its own subject, so evidence
for one never stands in for the other. MinIO backs local runs and never reaches
a deployment manifest, so it is deliberately not inventoried: reporting it would
claim coverage of something the deployed service does not run.

With Codefly local branch selection, the runtime compiles the gateway from the
selected Object Storage checkout and its sibling Go modules, using the Linux
architecture of the local Docker daemon. It packages the binary in the
gateway Dockerfile's runtime image and starts the resulting immutable image
ID. The build reports the checkout, branch, commit, tree and dirty state.
Set `SOS_GATEWAY_IMAGE` to test a specific locally prepared image instead.
Ordinary runs use the gateway release lock.

`SOS_GATEWAY_IMAGE` is honored. An override is a local build no registry serves,
so it is inventoried through the Docker daemon — which needs `syft` on PATH —
and covers the single platform the daemon holds. Its subject carries the image
ID and actual platform the daemon resolved the override to. Core scans that
immutable ID even if a local tag moves after inspection; caller-declared local
platforms are refused. An override whose reference the daemon does not hold is
refused rather than inventoried under an identity nothing named.

A failed scan, an unresolvable image, or a digest other than the one requested is
reported as an error, never as partial or complete coverage.

`cmd/image-sbom` writes that evidence to disk through the same scanner the agent
uses: core's `ImageSubjects` derives registry subjects through
`ExpectedFromImageReference` (which refuses bare tags), and
`CollectImageEvidence` / `WriteImageEvidenceIndex` collect and index them.
The Builder and command both validate explicit expected digests through core's
`ImageForSubject` path:

```bash
# the published multi-architecture image: one document per shipped platform
go run ./cmd/image-sbom -image "$(jq -er '.name + "@" + .digest' gateway-image.json)" -out sbom

# a locally built image, which no registry serves (needs syft on PATH)
docker build -t service-object-storage:e2e .
go run ./cmd/image-sbom -image service-object-storage:e2e -local -out sbom
```

Each document carries the digest it was scanned from in its own root component,
so it still names the image it describes once separated from the directory it
was written in. Every release runs the same command and publishes the documents
and an `index.txt` naming each digest and platform, as build artifacts of
`.github/workflows/release.yml`. The platform list lives only in
`internal/imageevidence`, which now contains only the service declaration and
calls core. A test asserts the platforms against the publisher's build step.
Document filenames include repository, platform and digest; each index
row contains platform (`-` if unstated), repository plus scanned digest, filename
and canonical inventory checksum (not the checksum of the formatted file).

## Develop

```bash
# regenerate stubs from proto (runs buf in codefly's pinned proto companion image)
codefly generate proto --proto proto --output . --template buf.gen.yaml

go build ./...
go vet ./...
go test ./...            # unit tests (mem backend)

# integration against real MinIO, on a host port Docker picks
docker run -d --name minio -p 127.0.0.1::9000 ghcr.io/codefly-dev/minio@sha256:6db9ae5fd307001ad5bb1899a8a4b8f69aebe982f95b7085416953b5f4cc22a5 server /data
MINIO_ENDPOINT=$(docker port minio 9000/tcp) MINIO_ACCESS_KEY=minioadmin \
MINIO_SECRET_KEY=minioadmin MINIO_BUCKET=sos-test \
  go test -tags integration ./internal/integration/...
docker rm -f minio
```

## Layout

```
proto/codefly/storage/v1/    the uniform API
gen/                         generated gRPC stubs
internal/backend/            Backend interface + s3, gcs, azure, minio, mem
internal/events/             in-process write-event hub behind Watch
internal/server/             gRPC ObjectStorage implementation (binding.go: bound calls)
internal/egress/             public-destination guard for bound calls
internal/config/             env configuration
cmd/service-object-storage/  the server binary
libs/go/                     client library for confined stores (see libs/go/README.md)
```

### Local bridge ownership

The local MinIO gateway and server share a Docker bridge. When Codefly supplies a recovery identity, the agent labels a new bridge with the same exact scope and workspace namespace as its containers. This lets permanent teardown recover the bridge after the agent exits. A normal stop keeps the containers and their bridge for restart.
