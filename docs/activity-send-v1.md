# Qualified activity Send v1

Native component for maintained-fork Issue17 / BrazikAI63. This does not yet
implement the paired BrazikAI cosmetic broker ledger or qualify live delivery.
Known-ID edit/delete keep their existing scoped APIs. Generic send uncertainty
and provider/material/question fences are unchanged.

## Explicit negotiation and wire

`[telegram] activity_send_v1 = false` is the legacy/direct default. Enabling it
requires both `trusted_broker = true` (validated loopback HTTP endpoint) and
`activity_indicator = true`. Bootstrap requires the private
`brazikaiActivityCapabilities` response before opening the native Store:

```json
{"ok":true,"result":{"protocol":"brazikai-activity","schema":1,"activity_send_v1":true,"native_op_proof":true,"cosmetic_ledger":true}}
```

Unknown, missing or rejected capability fails closed. Native
`--broker-capabilities` advertises `activity_send_protocols:[1]` and
`activity_send_default:0`. Direct/legacy Send and all final/edit/delete requests
contain no private activity fields. A qualified initial/reanchor Send adds only:

```json
{"brazikai_activity":{"schema":1,"op_id":"<native UUID>","session_id":1,"turn_id":1,"native_instance_id":"<native instance UUID>","payload_sha256":"<64 lowercase hex characters>"}}
```

The normal public SendMessage fields remain at the top level. These IDs are
private transport metadata, never model text or Telegram content. Installation
and worker are determined by the authenticated broker, not by this object.
The paired broker must strip metadata before Telegram IO.

Hash canonical UTF-8 JSON of the **public SendMessage only**, with recursive
lexicographic key sorting, ordinary JSON scalars/arrays and no extra whitespace.
The public keys are fixed ASCII field names. Optional absent fields stay absent;
no Unicode normalization or text rewriting occurs. Example canonical value:

```json
{"chat_id":-11,"link_preview_options":{"is_disabled":true},"message_thread_id":7,"parse_mode":"HTML","text":"🖥 ChatGPT · работаю."}
```

Its SHA256 is
`34f5a4580a72cc4aaf8a9314701e3454d4423c666f0d8ff05a08dcf131eb3fe6`.
Broker redaction/validation must reject a hash mismatch instead of accepting a
different final payload under the original intent.

## Durable native producer

`activity_send_ops` stores immutable op/session/turn/instance/chat/topic/hash,
creation time, state and nullable known message ID. It stores no prompt or
payload text. `activity_messages.op_id` is the replaceable current UI pointer;
clearing it never deletes the operation ledger. New local turns bind
`turns.instance_id` to their actual Store instance; nullable legacy turns are not
adopted as current activity producers or as proof for retained questions.

After the existing rate/cancel checks, the final phase is sampled. The
synchronous before-write callback hashes that exact public payload, verifies
the running turn/session/scope and current `app_instance_lock`, then commits
the new operation and current pointer in one WAL/FULL transaction before HTTP.
No model marker or caller-supplied flag grants this classification.

States are `sending`, `known`, `unknown`, `rejected`, `aborted`:

- Scoped valid success commits ledger receipt and current pointer atomically.
  CAS requires exact op/session/turn/instance/hash/current pointer and sending
  state. Wrong-scope, duplicate, superseded or late uncertain receipts cannot
  attach to another operation.
- Lost/5xx/invalid receipt becomes durable unknown. Reopen changes interrupted
  sending operations from older instances to unknown. UI clear/recovery cannot
  erase that outcome or create a fresh op to resend the same activity chain.
- Positive no-HTTP cancellation is aborted. Only explicit existing 429 rejection
  may become rejected and permit a fresh op after the existing limiter/backoff.
  There is no automatic retry loop or unbounded retry budget added here.
- A confirmed reanchor delete retires exactly its current known pointer before
  a different op is created. Unknown Send forbids reanchor of that turn. A new
  independent local turn does not inherit an eternal cosmetic ban.

The ledger is private metadata. Its future inventory/pruning must preserve
uncertainty; UI clear/recovery is not a retention or reconciliation policy.
The existing global40ms/group3500ms/private1000ms intervals, queue deadline,
total stop6s, cleanup ownership and initial owner-cancel guards remain.

## Paired integration gate

BrazikAI63 must pin this native source, implement the negotiated endpoint and
enable the flag for its qualified new personal profiles. It must not leave the
supported profile permanently opted out or enable it against an old broker.
No candidate pin or personal runtime is changed by this native PR.

Before IO the broker must independently join native op/current pointer/turn/
session/current instance and its own durable scope/outgoing grants, validate
the exact public hash, and retain the existing generic fence admission. Its
separate cosmetic ledger claims worker/op once before IO. Scoped receipt,
outgoing grant and known outcome commit before replying. Lost reply may leave
broker-known/native-unknown; that never authorizes a resend or new-op bypass.
An independent final remains an ordinary unsafe publication, without provider
replay. Existing generic unknown records are never reclassified or cleared.

## Offline evidence boundary

Ordinary Rust/loopback fixtures cover initial/reanchor 5xx, invalid scoped
receipt, independent final once, exact known CAS, reopen/no replay, new turn,
canonical hash, rejected/cancelled attempts and direct-mode payloads. These
native fixtures do not substitute for the later actual broker cosmetic-fence
composition tests. Existing ingress/questions/icons and delivery assertions
remain; no live account/model/Telegram/bridge/host probes are used.
