# Private question retention protocol v1 (fork Issue 13)

This default-off maintained-fork component extends question v2. The paired issuer,
material registry, prepared question shim and owned provider epochs belong to
[BrazikAI #53](https://github.com/Brazik123456789/BrazikAI/issues/53); parent
[BrazikAI #21](https://github.com/Brazik123456789/BrazikAI/issues/21) stays open until
that composition and its independent exact-source qualification are complete.
Local fake HTTP/RPC checks do not qualify live Telegram, provider authentication,
model turns, all-feature audio or the complete retention/cleanup product.

## Opt-in and private authority

The binary advertises `question_retention_protocols:[1]`,
`question_retention_default:0`, `question_retention_maintenance_stop:1`.
An installer must explicitly inspect protocol 1 before generating this config;
old question-v2 inspection does not qualify retention.

```toml
[telegram]
trusted_broker = true
questions_v2 = true
question_retention_v1 = true
question_retention_issuer_installation = "private-installation"
question_retention_issuer_worker = "assigned-worker"
question_retention_issuer_provider = "codex"
```

The existing trusted-broker endpoint must be an explicit literal loopback URL.
Before opening SQLite or polling, the broker's `brazikaiQuestionCapabilities`
result must contain exactly this additional object, including the pinned issuer:

```json
{"question_retention":{"schema":1,"staged_enqueue":true,"control_validity":1,
 "qualified_shim_recheck":true,"issuer":{"installation":"private-installation",
 "worker":"assigned-worker","provider":"codex"}}}
```

There is no trust-on-first-response or silent v1/v2 fallback when retention is
configured. Private proofs use `brazikaiQuestionRetentionProof` through the worker's
scoped virtual token. This method must never be forwarded to real Telegram. Model
output, visible question headers and opaque request keys cannot issue authority.
The Rust structs in `src/question_retention.rs` are the strict wire schema;
unknown fields are rejected. Shared approved producer/consumer records are in
[Issue 13](https://github.com/Brazik123456789/telecodex/issues/13#issuecomment-7670026449)
and [BAI 53](https://github.com/Brazik123456789/BrazikAI/issues/53#issuecomment-7670036659).

## Native transition, not a broker SQL rebind

Provider epoch UUIDs, native `question_epoch` integer and `manual_generation`
integer are distinct. Every new native question set snapshots its generation.
A legacy snapshot may be backfilled only after the native exclusive instance
lease and only for an unrevoked exact-current thread/epoch; changed or unknown
legacy origins remain unproved. Existing schema-2 sidecars are not upgraded.

Before an awaited automatic ThreadStarted binding update, native requests
`purpose:prepare_binding` with its exact current session/owner/chat/topic/thread,
binding epoch and manual generation. The issuer independently proves its OWN
verified contiguous checkpoint chain, persists its intent, and returns a bounded
chain with monotonically increasing cutover IDs. Native verifies the pinned
issuer, tuple, hashes and target before one SQLite CAS applies the changed thread,
`question_epoch+1`, unchanged manual generation and a `question_retention_edges`
row in `applied` state. A dormant multi-cutover chain can form one native edge.

`purpose:confirm_binding` includes the native edge ID. The issuer independently
reads that applied edge and current native tuple, then returns the exact prepared
proof as `native-confirmed`. Native confirms only the still-current tuple. A
failed/unknown confirmation leaves `applied`; it is retried only as this idempotent
readback operation, never as provider turn replay. Provider writes require a
confirmed binding. Full answer proofs fold native edge segments against the
original-question-to-current-target OWN chain, preserving its immutable origin.

Normal native bootstrap performs a one-shot confirmation of current applied
edges after its exclusive Store lease and before activity recovery, provider
children or polling. Stored issuer must equal the private pinned configuration;
confirmation only updates that exact edge and never changes inbox status or
replays a provider request. A failed confirmation keeps bootstrap held. The BAI
controller also needs a reachable preparation path under its OWN recovery lease:
its readonly native-edge/transition JOIN can idempotently confirm its own app
journal before readiness permits native boot, without writing native SQL. Native
boot must then confirm the native edge before ingress; app-only confirmation is
not a provider-write grant. Both layers require paired runtime qualification.

Explicit stop/revoke, clear/reset, cwd/template changes and changed manual thread
attachment invalidate generation/binding. Explicit `/use` attachment increments
manual generation even for the same thread ID; automatic observation/completion
of that same ID does not. They cannot acquire an automatic alias.
SIGTERM/SIGINT process shutdown does not call manual stop/revoke or change that
generation. This capability does **not** certify that all official writer
processes stopped: the BAI owner/helper must prove that separately. Interrupted,
failed or unknown RPCs remain uncertain; shutdown never classifies them completed.

## Fresh answers and durable text controls

A schema-3 text reply uses exactly the existing `brazikai_question_reply` five
keys (`schema`, `request_key`, `question_id`, original `message_id`, control
`revision:1`). This is only a typed marker: native then requests its private proof.
Normal current-binding schema-2 replies retain their original contract.

`purpose:answer`, `stage:enqueue|provider_write` binds immutable original question
message, owner/chat/topic/request/thread, `origin_binding_epoch`, separately observed
`current_binding_epoch`/current thread and unchanged manual generation. Answer
update IDs on the wire are **virtual**; the issuer derives real ingress identity
from its canonical signed sidecar and durable broker journal. A new schema-3 grant
has `control_validity:{schema:1,kind:"durable-text",manual_generation,expires_at:null}`.
The historical media-derived schema-2 origin expiry is not removed or reinterpreted.

Fresh answer source is discriminated: `direct_text` and `complete_asr` carry their
actual fresh answer `message_id`; `callback_option` carries callback query ID,
original question message ID, canonical option index/raw-label hash, exact callback
data hash, canonical control revision 1 and source receipt hash, without inventing
an answer message. All variants carry real/virtual update IDs, sidecar hash,
received-at/expiry from **new ingress**, and normalized-answer hash. The full source
tuple and stable grant ID remain unchanged between enqueue and provider write.
Native independently matches its actual ingress, owner/topic, question receipt,
canonical option and native stored value. Complete ASR is an issuer/material
registry assertion qualified separately by the paired runtime, not a local model
feature added by this fork. Old expired files/history are never reread or revived.

Only an already known-completed parent may start a retained late turn. The first
fresh answer can enqueue for a verified pending target; no provider write occurs
until native binding confirmation. Following answers use qualified steer or the
existing serialized queue after a definite rejection/completion. Native awaits a
private pre-write check for turn/start, turn/steer and the full live answers RPC;
the qualified BAI shim separately claims/rechecks immediately before official
stdin. Explicit cancel and existing UNKNOWN/owner/topic/material/approval guards
remain effective. A read-only enqueue proof failure admits no answer or provider
write and reports a hold; it does not pretend the answer was delivered.

Canonical digest uses recursively sorted Unicode-scalar/UTF8 JSON keys, preserved
array order and RustUnicodeWhiteSpace_v1 trimming without NFC. The answer-set
hash includes all native accepted receipt/revision history, not only the latest
answer. Full RPC proof checks current answer receipt revisions; historical digest
metadata does not import old files. Retained prompt v2 contains human question
index/text, answer revision and answer, with logical-conversation wording. It
contains no opaque request/turn/question or proof/epoch/signature identifiers;
legacy q2 prompt v1 is unchanged.

## Hard media TTL and qualification

Questions/approvals/goals are durable control metadata outside disposable provider
epochs. They must not retain expired media indefinitely. The paired manager's
maintenance stop must not inject `/stop` or revoke questions. At the hard deadline,
positive OWN official-writer stop permits reclaim-only old namespace cleanup;
unknown stop/delete remains held. Without a verified resumable target/checkpoint,
new work stays held. A known-completed text question can receive a new text,
complete-ASR or canonical option answer after verified rotation without reviving
old media. This fork consumes that authority; it does not implement BAI's scheduler,
writer-stop attestation, cleanup or authentication.

A known terminal native turn closes its steer receiver before awaited process
shutdown, then drains it with `recv()` until `None` as documented by Tokio 1.50.
Buffered unread inputs get an explicit not-dispatched rejection, allowing the
existing serialized queue fallback even while the old active handle still exists.
Later sends to the closed receiver fail before dispatch. Already sent/unacknowledged
pending steers remain UNKNOWN; an unconfirmed turn exit or early channel/RPC error
never becomes a generic queue authorization. This fixes native PR16 QA P2 without
adding a fixture-only native-completed barrier to the ordinary user flow.

Required text gates remain fmt, locked no-default tests, all-targets clippy with
warnings denied, build, ingress, icons and all 23 legacy + 9 q2 question journeys.
The same existing question entrypoint also runs eight retention lifecycle variants:
text, callback, synthetic complete-ASR source, restart, full live answer map,
explicit stop, unresolved parent and lost-confirmation restart without replay. Exact-source immutable binary/lock receipt,
paired BAI composition and fresh independent QA are required before promotion.
Rollback disables retention and restores a qualified binary while preserving its
private journals; an old inspector/binary must never be presented as retention
qualified. Live acceptance and unresolved cleanup work remain separate.
