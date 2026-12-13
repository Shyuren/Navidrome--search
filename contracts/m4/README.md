# UDS v1

Use the exact socket, verb and path in `v1.schema.json` → `x-routes`.
The last two columns select the request and reply from `$defs`. Null means
an empty GET body. Errors use Failure with the status in `x-errors`.
Ready with ready=false uses 503. Metrics is UTF-8 Prometheus 0.0.4 sample
lines with LF termination and optional unique labels from x-labels.
The server owns static metric names. No user-derived names or labels.

## Transport boundary

Check Access::authorize on each accepted Linux stream before parsing.
Pass all original header occurrences to Size::length before buffering.
Reject ambiguous lengths before HTTP normalization, including repeated
identical lengths. GET may omit the length for an empty body. Route::read
checks the actual length. Batch and Delta requests allow 8 MiB, other
requests 32 KiB and all replies 512 KiB. Use decode and Message::encode
or Route::respond for validated wire data. Plain Serde derives are internal
DTO conversions. Do not log messages, peer input or query text.

## Additional constraints

JSON Schema cannot detect duplicate keys, integer token spelling, byte
limits, hashes or ordering. Reject these violations during decoding.
All object keys except the six extensions below are required, including
nullable fields. Reject Unicode
controls and credential shapes in public strings. Compare libraries in
UTF-8 byte order, strictly increasing without wildcard. An inverted year
range must short circuit at the caller. A put supplies one complete group
of 1–2048 documents for the event key. Delete supplies null. Check consecutive
sequence numbers starting at from. The store checks the durable watermark,
part order, owner, replay conflicts and publish digest.

Hash the compact UTF-8 JSON array of Doc in schema property order at
every level, retaining array order, literal non-ASCII, and no whitespace.
Digest is SHA256 over the ordered concatenation of raw 32-byte hashes.
counts follows song, album, artist. Run vectors.py to regenerate the
shared [type, raw, accepted] corpus and the two-part hash example.

## Projection

baseline.json pairs the frozen Python records with their narrow public
projections. For the single-instance examples use the upstream ID as
instance and decimal library ID. ArtistEdge main maps to primary.
Evidence uses MatchEvidence.role or field when absent. Confidence uses
search_rank._confidence values 0 through 3. Negative confidence is
ineligible. Lane bits in order are literal, combination, pinyin, typo,
longtail, work_kb, semantic. Bits 5 and 6 must each be set exactly when
the corresponding evidence is present. Spans are half-open scalar offsets. A relation and related key
travel together. The lease owner checks the actual query span, scope,
indices, authorization, lease expiry and one-search/one-rank state.

## Reserved M5 fields

Omit default values on canonical output, including before hashing Batch
rows. Accept explicit defaults on input. Doc defaults to empty works and
credits and null embedding_ref. Search defaults semantic_mode to off.
Ready defaults kb_version and embedding_model to null. Nested objects
require every field. Titles, names and aliases in these references use
the Query limits of 1–256 Unicode scalars. Only public metadata and
vector identifiers are allowed. M4 does not activate either new lane.
