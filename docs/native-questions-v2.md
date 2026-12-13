# Opt-in question protocol v2 (fork Issue 9)

This component is an implementation candidate, not an accepted BrazikAI runtime.
The parent integration is [BrazikAI #21](https://github.com/Brazik123456789/BrazikAI/issues/21),
after the separate provider/media composition in #26. No Telegram activation,
provider login, real model turn or voice integration is implied by these fixtures.

## Compatibility and presentation

`telegram.questions_v2 = true` explicitly selects the new contract. Its default
is false: legacy questions, controls and all 23 legacy I/O journeys remain intact.
No history import or runtime activation is performed. Additive schema migration and
SQLite tables retain the private request, all question IDs/text/options, owner,
logical session, native thread/parent turn/request/item, canonical message receipts,
answers, answer revisions and input receipts. Session binding epochs prevent an
old question becoming current again after clear/rebind/cwd changes. Explicit stop
revokes question sets even when the parent turn is already idle.

All one to three questions are published independently without waiting for any
answer. Each has exactly one canonical message and its own option callbacks. The
first visible line is **Вопрос от Codex**; the second is the swipe/reply hint.
Headers, hints and user-supplied question/options text use supported escaped HTML
and ordinary Unicode emoji. There are no arbitrary color/CSS or fake-link claims.
Free text is a reply to the exact question, without a command or arming step.
Equal visible text never merges distinct question IDs. A question exceeding one
4096 UTF-16-unit message is retained and reported as unavailable; it is not split
into multiple ambiguous canonical messages or silently truncated. This is a
bounded component limitation, not completion of the shared style renderer #24.

Display uses a durable prepared → sending → received/unknown outbox. Sending is
claimed before I/O, and only the confirmed chat/topic/message receipt enables an
answer. An unconfirmed send or failed receipt commit is held, never blindly sent
again by `/questions` or restart. Rendering/display failure preserves the request
and accepted answers and produces a scoped service notice. `/questions` reports
saved answers and receipt counts; it does not reconstruct a response channel.

## Answers and late continuation

While the native responder is live, replies/options update durable per-question
answers in arbitrary order. A repeated update, source message/callback receipt,
or unchanged answer does not submit again. Changed answers have durable revisions.
Partial answers are `question_saved`: known local facts, not claims of native
acceptance. Only a full map transitions to `answering` before the existing one-shot
native response. Resolution, completion and uncertain delivery keep the existing
native input journal semantics; no partial JSON-RPC response is invented.

After an authoritatively **completed** parent turn, a new valid answer can queue
one ordinary turn in the same bound native thread. Its prompt identifies the
original request, turn, question, text, answer and revision. Previously saved local
partials accompany it and inherit that explicit dispatch's outcome. Further
answers use the existing qualified `turn/steer`; the normal queue serializes a
following turn after completion or a definite rejection. A readiness notification
bridges queue/startup without another native worker or arbitrary sleep. A bounded
readiness timeout retains the answer and reports a hold.

A live RPC channel is never restored after restart. A persisted completed parent
can admit a new explicit late answer; an interrupted/open/failed/unknown parent is
held. Stop/revocation, changed binding, unknown dispatch (including before turn
link), wrong owner or wrong topic cannot authorize continuation. Native unknown
acceptance never falls back to a new turn. Approvals and the ordinary steering,
material-only and native RPC loop contracts remain separate. A stale Cancel
button cannot stop a later turn; explicit `/stop` remains topic-scoped.

## Private broker extension draft

`--broker-capabilities` retains the v1 batch/activity promises and adds
`question_protocols: [2]`, `question_protocol_default: 1`. An old launch inspection
qualifies only its existing v1 fields; it does **not** qualify v2. A future BAI #21
launcher must explicitly require protocol 2 and enable its config. Existing BAI
launch configuration leaves v2 disabled.

With both `trusted_broker=true` and `questions_v2=true`, bootstrap requires an
explicit loopback extension before opening the database or starting polling:

```json
// POST /bot<virtual-token>/brazikaiQuestionCapabilities, result:
{"protocol":"brazikai-question","schema":2,"outbound_receipts":true,"qualified_replies":true}
```

An unknown method, legacy `true` result, or missing/wrong capability fails closed.
This method and the following fields are broker extensions, never real Bot API
passthrough. The broker must strip private fields before real Telegram forwarding.
Direct standalone Telegram uses no extension and remains testable with fake HTTP.

A canonical `sendMessage` additionally carries `brazikai_question`:

```json
{"schema":2,"request_key":"opaque-request-uuid","question_id":"native-question-id",
 "question_index":0,"question_count":3,"revision":1,"owner_user_id":100,
 "native_thread_id":"thread","native_turn_id":"turn",
 "native_request_id":"string-or-integer","item_id":"item"}
```

The broker binds this immutable origin to its authoritative installation, worker,
provider, owner, chat/topic and confirmed outgoing receipt. It must not infer a
grant from the visible header, model text or opaque request token. Callback IDs
also require their existing originating-message mapping. Callback data contains
only the opaque key, question index and action, never native IDs or answer text.
Canonical messages are immutable in this version, so receipt revision is 1;
answer revisions are separate durable records.

A qualified text reply is one virtual Update with the ordinary owner message and
an additional `brazikai_question_reply`:

```json
{"schema":2,"request_key":"opaque-request-uuid","question_id":"native-question-id",
 "message_id":501,"revision":1}
```

The native side independently matches its exact durable canonical receipt,
question, owner, topic and current binding. The extension requires trusted v2 and
cannot accompany a material batch. Forwards, captions, attachments and ordinary
batch constituents still bypass question/command interpretation. A future voice
hook must preserve this independently verified identity through ASR; no generic
`material_only` bypass is granted here. Unknown receipt/header-only replies are
held, not authorized. The BAI #26 author reviewed this interface direction;
actual BAI grant storage, metadata stripping, broker qualification and voice wiring
are **not implemented in this fork PR**.

## Offline qualification and rollback

Use the committed Rust 1.95.0 and Cargo.lock, `--no-default-features` (audio=false):
fmt, locked tests, clippy, and affected actual localhost HTTP/WebSocket/SQLite
journeys. The default `tests/questions_io.py QUALIFIED_BINARY` runs the unchanged
23 legacy journeys plus opt-in `questions_v2_io.py` lifecycle cases. Existing
`ingress_io.py`, icons and activity gates remain required. BAI's exact-pin full10 route includes these additive cases through the existing
questions entrypoint plus actual prepared question/voice composition. The combined
source incorporates the accepted activity deadline/phase fix from master: current
phase is rendered after the rate permit, and cancellation plus late-question
authorization are checked before the provider future is polled. No overlay or
skipped guard is needed; current-head qualification and independent QA remain
required before integration.

Keep exact source SHA, feature/lock digest, binary hash and immutable build receipt.
Do not label an earlier immutable reader as a rebuild of this candidate. Independent
QA and the coordinator decide integration. Rollback disables the opt-in configuration
and restores a qualified binary; preserve the private SQLite journal and bindings.
Legacy mode holds old question receipts rather than replaying native responses.
This does not qualify all-features/audio, live Telegram or a complete provider stack.
