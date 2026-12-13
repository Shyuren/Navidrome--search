# M3 private Subsonic resolve batch

This specifies an optional upstream Go extension and its Python client. This
repository implements the client, not the upstream patch. T-11 owns wiring and
the rollout gate. The optional resolver is mounted by the Go HTTP server at
`POST /internal/v1/subsonic/resolve`. It is a private service route; the public
`/rest` router never forwards to it. The route accepts only
`application/x-www-form-urlencoded`, caller credentials and repeated
`musicFolderId`, `songId`, `albumId`, and `artistId` fields. It is limited to
64 IDs and a 64 KiB body.

## Route and TLS

`SUBSONIC_BATCH_ENABLED` defaults to false. Enabling it requires a fixed HTTPS
private IP (`BATCH_ORIGIN`), a client certificate and a CA bundle. Both ends
verify certificates with mTLS. The HTTP client disables proxy environment
variables and redirects and creates a fresh client for each caller. Certificates
are issued by the private CA and rotated by replacing the active secret,
reloading the resolver, then retiring the previous certificate after its
maximum request lifetime. A failed rotation leaves the old pair serving.

Allowed addresses are RFC1918, loopback and IPv6 ULA literals. No DNS, user info,
path, query or fragment is accepted. The server certificate needs an IP SAN for
the fixed origin. The CA bundle verifies the server; `client_cert` accepts a
combined PEM or `(certificate, key)` pair. An injected transport is a trusted
adapter/test boundary and must provide equivalent protections in production.
T-11 must verify instance identity against the configured catalog source.

Illustrative Go mounting (adapt names to the deployed Navidrome version):

```go
tlsConfig := &tls.Config{
    MinVersion: tls.VersionTLS12,
    ClientAuth: tls.RequireAndVerifyClientCert,
    ClientCAs: proxyClientCAs,
    // VerifyConnection also restricts the permitted proxy certificate identity.
}
private := chi.NewRouter()
private.Use(requireProxyCertificateIdentity)
private.Use(rejectIdentityHeadersAndURLQuery)
private.With(limitBody(64 << 10), requireFormContentType,
    originalSubsonicAuthentication, originalClientVersionFormat,
    concurrencyLimit(1)).Post("/internal/v1/subsonic/resolve", resolve)
server := &http.Server{Addr: privateAddress, Handler: private,
    TLSConfig: tlsConfig, ReadHeaderTimeout: 2 * time.Second}
// ServeTLS on the private listener; never mount on the public /rest router.
```

Reject non-POST methods and nonempty URL queries. Verify certificate chain,
validity and clientAuth usage, restrict proxy certificate identity, and apply an
IP ACL. mTLS supplements original caller authentication; it never replaces it.
Reject Authorization, Cookie, Remote-User, X-Remote-User, X-Auth-User,
X-Forwarded-* and X-Auth-Request-* headers. Do not log credentials, form bodies
or caller object payloads. Raw form validation must retain duplicate scalars
and unknown keys so middleware cannot silently discard them.

## Go handler transaction

The handler authenticates the caller before opening a read transaction and
projects the requested folder IDs into the pinned catalog generation:

```text
validate raw form and total counts; authenticate using original middleware
begin read-only transaction with one consistent snapshot
    pin source/generation and ACL revision
    allowed := read caller ACL using this transaction
    require nonempty target subset of allowed, otherwise Subsonic error 70
    for each kind and requested ID:
        parameterized entity/membership query intersects IDs and target folders
        exclude missing/deleted entities; names never prove membership
        shared artists require a live authorized membership edge in target
        omit nonexistent and unauthorized IDs identically
        read caller star/rating/play state using the same transaction
        project artist/release relations through target membership edges
        calculate counts only inside target, or omit them
        emit only requested IDs of this kind, once each
    verify ACL/generation stability under the database snapshot semantics
    if immediate concurrent revocation is required, hold an ACL read lock through
        materialization or reject a changed ACL revision
    materialize original serializer objects before releasing the transaction
commit; render root and resolve{musicFolderId[],artist[],album[],song[]}
```

An object outside the request set, a duplicate, an incorrect type, a changed
folder set, or a malformed envelope rejects the complete response. Missing or
unauthorized objects are omitted. The client reorders accepted rows locally to
the original request order and never turns a failed batch into stock per-ID
reads.

Use bound parameters for ID/scope lists, typed tables and the transaction handle
for every ACL, membership, relation and user-state query. A pre-transaction ACL
check is insufficient. Nested songs/albums cannot introduce unrequested objects.
Local catalog library numbers do not establish current subset authorization.

Allowed scalars are caller `u/t/s/p`, `c/v/f/format/player`, and required
`shape=search|search2|search3`. Repeated positive `musicFolderId` specifies target.
Count the raw 1–64 typed IDs before deduplication; reject repeats within a type,
duplicate folders/scalars, malformed UTF-8/percent escapes, unknown keys,
query/filter fields and empty scope. IDs are nonblank strings of at most 255
characters without controls. An identical ID in different types is distinct.

Responses echo exactly the target folder set; songs require `id/title`, albums
and artists `id/name`. Optional `musicFolderId` must belong to target. Missing
caller state remains absent, never a fabricated zero. Optional `artists` credits
carry `id/role` (`main`, `featured`, `album-artist`, `writer`); only an explicit
`mainArtistsComplete=true` and an exact complete catalog main set permit recording
folding. Scalar `artistId` proves a relation, never a role or completeness.
Unproven cross-library counts are removed by the client.

Malformed forms return 400, oversized bodies 413, rate limits 429 without retry,
scope failure original error 70, and authentication original protocol errors.
Scope failures return no partial success. Protocol version must be 1.16.1.
Malformed/extra/duplicate/type-mismatched objects reject the whole packet;
omitted IDs are decided absence.

## Example

```text
POST /internal/v1/subsonic/resolve
Content-Type: application/x-www-form-urlencoded

u=listener&t=opaque-token&s=opaque-salt&c=client&v=1.16.1&f=json&shape=search3
&musicFolderId=1&musicFolderId=2&songId=s1&songId=s2&albumId=al1
```

The JSON response repeats values in arrays under `resolve`:

```json
{"subsonic-response":{"status":"ok","version":"1.16.1","resolve":{
  "musicFolderId":[1,2],
  "song":[{"id":"s2","title":"Second","albumId":"al1","musicFolderId":1},
          {"id":"s1","title":"First","albumId":"al1","musicFolderId":1}],
  "album":[{"id":"al1","name":"Album","musicFolderId":1}]}}}
```

Use token/salt or original password representation according to caller method;
the credentials above are illustrative placeholders. XML (`f=xml`) uses repeated
elements with the same names, including groups of one:

```xml
<subsonic-response xmlns="http://subsonic.org/restapi" status="ok" version="1.16.1">
  <resolve>
    <musicFolderId>1</musicFolderId><musicFolderId>2</musicFolderId>
    <song id="s2" title="Second" albumId="al1" musicFolderId="1"/>
    <song id="s1" title="First" albumId="al1" musicFolderId="1"/>
    <album id="al1" name="Album" musicFolderId="1"/>
  </resolve>
</subsonic-response>
```

## Python wiring and fallback

T-11 pairs `recall(reader, batch_enabled=client.enabled)` with
`build_hydrate(transport, batch=client, stock_verified=matrix_passed)`. Stock
transport uses only caller credentials, request-isolated cookie state and
`read_frame` with the shared decode budget. Its cancellation closes the stream
and waits for actual IO termination before returning. BatchClient provides this
cleanup for its own real HTTP client. There is no cross-request object,
authorization, negative-result, cookie or user-state cache.

| Scope and capability | Behavior |
| --- | --- |
| Empty target | Empty groups; no reads |
| target equals allowed, verified stock version | Bounded stock ID reads |
| target equals allowed, unverified stock version | Batch required; otherwise unavailable |
| Explicit strict subset | Batch required; otherwise unavailable before recall lease |
| Batch failure/version mismatch/429/TLS error | Safe fallback; never stock subset reads |
| ACL or allowed/target set changes | Discard whole batch, cancel and drain siblings |

Unavailable search2/search3 enhancements return the original request once; old
`search` under ids mode fails in a controlled way. T-08 owns dispatch/serialization.
Internal hydration can represent a continuous decided prefix after timeout;
catalog ranking falls back if unresolved candidates can affect order. T-08's
serializer also rejects incomplete windows. Recall reads one source/generation
lease including published alias_target bindings; never call mutating
`bind_catalog_aliases` on an immutable read lease.

Use one monotonic absolute deadline for queueing, authorization, recall, reads,
final scope checks, ranking and outer serialization. T-11 reserves fallback and
serialization time (same host 400 ms, public network 1500 ms defaults). Stock
multi-read cannot provide an atomic snapshot; deployments requiring it force
batch. Permission changes after stock's final check are outside its guarantees.

Per event loop/worker: active recall/hydration phase limit 4, per-request ID reads
6, global ID reads 12, stock plan at most 24 calls, and batch HTTP limit 1 shared
across client instances. Plans rotate groups, cover the page before two spares,
deduplicate `(kind,id)` and aggregate two or more same-album songs. Album reads
verify album ID and intersect candidate songs with matching `albumId`; reuse the
main album only if separately requested. Over-budget windows cannot be advertised
complete. Multiple workers need total-budget allocation or a central limiter;
these semaphores are not distributed limits.

## Rotation and deployment checks

1. Issue serverAuth and clientAuth certificates. Distribute server CA to proxy
   and client CA to listener. Keep service-only private keys outside this repo.
2. Add next CA/identity before switching leaves. Atomically replace cert/key files
   and reload listeners; each new client call reloads the configured pair.
3. Probe a real caller: IP SAN, chain, expiry, instance identity, JSON/XML and
   missing/untrusted client rejection. Failed probes keep batch disabled and
   the previous working configuration available.
4. Drain maximum request lifetime, then retire old identity/CA. Use short-lived
   certificates or deployment revocation; this client has no CRL/OCSP manager.

Before stock rollout, run the nonadministrator matrix on the deployed version:
allowed/denied libraries, explicit all/subset, missing/moved IDs, shared artists
and counts, dynamic ACLs and caller state. Confirm public routing cannot reach
the internal path. Before batch rollout repeat inside the transaction and test
certificate rotation/mismatch, 302 rejection, malformed responses, 64/65 IDs,
body limit, extra keys/identity headers, duplicates, JSON/XML repetition, version
and scope-set mismatches. Locked tests do not replace real Go/mTLS deployment
checks. The contract tests cover JSON and XML repetition, over-set rejection, omitted
objects, origin and mTLS policy, body/ID limits, duplicate fields, redirect
rejection, disabled mode, and the single-flight batch semaphore.
