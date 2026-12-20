# Durable output delivery (Issue #53)

Provider execution and Telegram publication are separate facts. Native App Server
notifications retain the genuine thread, turn and completed item IDs. Completed
items enter SQLite **before** the bounded UI queue. Telegram failures never
propagate through that queue into the provider event loop, request an interrupt,
replay a prompt, or change a positively completed provider result to failed.
Authorization, question, owner-stop, shared-dialog and uncertain-provider guards
remain awaited and fail closed. EOF alone is not provider completion.

A duplicate completed item ID with identical scope/phase/content is ignored;
reuse with conflicting content is held. Different IDs containing identical text
remain distinct. An uncertain chunk stops that item. Legacy uncertainty also
holds subsequent items and artifact delivery. Error/finalization paths do not
append and republish pending commentary. Explicit Telegram `retry_after`
rejections retain the bounded three-attempt budget with a fresh operation and
revision; uncertain writes do not receive that treatment.

## Private archive and diagnostics

`produced_outputs` records session/turn, provider status and IDs, delivery status,
`delivery_finished_at`, archive/source paths, retention status, file manifest,
size, expiry and a bounded private execution diagnostic. Human failure messages
never include opaque JSON-RPC code/data; complete diagnostics remain in private
tracing and a bounded SQLite copy. `produced_items` records completed item identity, phase and text.
`delivery_ops` retains immutable operation proofs, state and minimal confirmed
Telegram receipts. These are private SQLite records, not model input or public
status payloads. Existing terminal turns/session/input records are not rewritten
by the additive schema/recovery migration.

Final regular files are copied and fsynced into a separate private
`.telecodex/outputs/` archive before any artifact upload and workspace cleanup.
The manifest contains file field/name/SHA256/size. Directory capabilities open
**every absolute path component** with `openat(O_DIRECTORY|O_NOFOLLOW)`;
`mkdirat`, `fdopendir/readdir`, child `openat` and `unlinkat` keep enumeration,
creation, copy, hash, upload reads, expiry and workspace cleanup relative to the
pinned descriptors. Upload consumes an already opened regular file, never a
reopened child pathname, and verifies its saved digest again. Directory identity
checks only hold cleanup/diagnostics after replacement; actual IO always uses the
original descriptors, so a later rename cannot redirect it. Symlinked directory
ancestors are rejected even when the file basename is regular. An unavailable or
replaced boundary preserves provider completed and the source workspace.

This filesystem boundary is qualified on Linux. Symlink aliases in configured
output/archive absolute paths are not supported. Other platforms have no new
qualification claim; non-Unix output archive IO fails closed. Input/temp
workspace cleanup does not delete the archive. Failed archive IO preserves and
records the source workspace for diagnosis. Restart may finish a pending archive;
it never resumes provider work or submits a delivery operation.

Limits: 1 MiB completed text and 128 items, 32 MiB/64 regular archived files per
turn, 512 delivery operations per turn, 256 MiB content reservations across
unexpired turns, seven-day TTL. Directory enumeration and UI queue size are
bounded. Overflow is explicit (`held_retention` / `held_retention_quota` or
`retention_state=quota_exceeded`); excess content is not promised retention or
publication. New provider dispatch is held if archive reservations are exhausted.
The archive quota bounds retained content, not arbitrary files created by a
provider elsewhere in its workspace or existing conversation history/metadata.

Expiry runs at startup and new turn admission. It removes archived content and
completed-item text, preserving operation tombstones/receipts and provider status.
Expiry is never permission to resend. No automatic output recovery/resubmission
UI is introduced. Inspect the private tables to distinguish known, unknown,
queue/quota/transport holds and retained files.

## Opt-in broker wire protocol v1

`[telegram] delivery_v1 = false` is the default. Enabling it requires
`trusted_broker=true` with the existing explicit loopback endpoint validation.
Startup calls `brazikaiDeliveryCapabilities` and requires:

```json
{"protocol":"brazikai-delivery","schema":1,"operation_receipts":true,"receipt_lookup":true,"file_uploads":true}
```

A qualified `sendMessage` / `editMessageText` adds private `brazikai_delivery`:

```json
{"schema":1,"op_id":"opaque-uuid","session_id":1,"turn_id":2,"native_instance_id":"opaque-instance","provider_thread_id":"genuine-thread","provider_turn_id":"genuine-turn","item_id":"genuine-item","chunk_index":0,"revision":0,"method":"sendMessage","chat_id":100,"message_thread_id":7,"payload_sha256":"canonical-public-json-sha256"}
```

The full serialized proof is committed to `delivery_ops.proof` with
`state=sending` **before** HTTP. The row also has `op_id, turn_id, item_id,
chunk_index, revision, method, state, receipt`. Scope/owner qualification follows
`delivery_ops.turn_id → turns.session_id → sessions.id`; the native instance
matches `turns.instance_id`. The broker derives worker identity from its
authenticated token and validates the row, method, tuple and digest through
read-only native SQLite. Caller-supplied IDs alone grant no authority.

`payload_sha256` uses recursively sorted UTF-8 JSON, no whitespace and no private
proof, as in activity-send v1. The proof is never forwarded to Telegram.
For multipart `sendDocument/sendPhoto/sendAudio/sendVideo`, the private field is
JSON text and the proof additionally includes:

```json
{"file_manifest":{"field":"document","filename":"answer.txt","sha256":"raw-bytes-sha256","size":23}}
```

The public digest descriptor is
`{"chat_id":100,"message_thread_id":7,"document":{"filename":"answer.txt","sha256":"raw-bytes-sha256","size":23}}`.
Omit `message_thread_id` for zero; no MIME field is sent in this protocol. The
broker must independently verify field/name/length/hash against the uploaded raw
bytes and native manifest/proof. Artifact item identity is `artifact:<filename>`;
its provider thread/turn comes from the genuine terminal notification.

A lost response causes **one** read-only `brazikaiDeliveryReceipt` call with
`{"brazikai_delivery":<the same full proof>}`. A known reply is
`{"schema":1,"op_id":"same-id","state":"known","message":<Telegram Message>}`.
The message must match chat/topic and have a positive message ID. Unknown, absent,
rejected, malformed, foreign-scope or unavailable lookup results do not authorize
another send. Native never retries the original POST to resolve uncertainty.
The paired broker must return the stored receipt/unknown for duplicate operation
IDs without a second Telegram write and reject any changed tuple/digest.

Legacy calls and activity-send v1 keep their prior qualification/fencing rules.
Successful exec-review process exit remains execution evidence, but its CLI JSON
may lack a provider turn ID. No ID is invented: such uploads are **not qualified
for delivery v1**, are held, and their files remain archived. Default legacy
review delivery remains available with explicitly missing identity in its local
operation row. This does not change ordinary App Server turns containing human
review text: those use their genuine IDs and the qualified protocol.

## Qualification boundary

`tests/delivery_io.py` drives a compiled native executable with owned fake
provider/WebSocket, broker/HTTP, SQLite and temporary files. It covers two accepted
steers during a true output HTTP timeout, provider completion, lost response
lookup, real unknown/restart, duplicate event versus equal-text distinct items,
partial long output, artifact/final failure, two scopes and provider EOF unknown.
Focused file-boundary journeys cover normal output, a symlinked `out`, a
symlinked source ancestor, an archive ancestor symlink and ancestor replacement
during an actual HTTP await before upload. Descriptor tests also swap a parent
after pinning it and verify that read/write/expiry cannot reach the replacement.
It is offline qualification, not live model/Telegram or user acceptance.

This native prerequisite requires the separately qualified BrazikAI #145 broker
implementation. Its PR alone does not establish integration or runtime activation.
