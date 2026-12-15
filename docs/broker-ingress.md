# Trusted broker ingress extension

The optional `telegram.trusted_broker = true` configuration accepts a version 1
`brazikai_batch` field on a virtual Telegram Update. This requires a loopback HTTP
`telegram.api_base`; a separately authenticated broker owns the real Telegram
poller. The extension is disabled by default and does not change Runner/Store
ownership, native queueing, approvals, or offset journaling.

A release contains one anchor `message` and a `brazikai_batch` object with
`version: 1`, a nonempty `batch_id` (at most 128 bytes), and `messages` (1–32).
The first constituent must equal the anchor. All constituents must have the same
non-bot owner, chat ID/type and topic, distinct message IDs, and no topic edit.
Serialized batch size is limited to 256 KiB. Validation precedes side effects.
The ordinary allowed-user lookup remains mandatory.

The app combines material text/captions, forward metadata, album IDs and quoted
reply text, downloads constituent attachments through the existing attachment
path, and calls the existing enqueue_turn once. Batch material never answers a
pending question, executes commands or steers a running turn. Ordinary forwarded
text and media captions receive the same material-only interpretation. Direct
owner text retains native command, question and steering behavior.

Reply attachments are intentionally excluded: a referenced message is not itself
an authorized constituent. The broker must explicitly admit an attachment as a
constituent when policy permits it. The original source fields are retained in
the durable native update journal; metadata in the prompt is untrusted material.

Qualification uses synthetic Rust/loopback fixtures only. No live model or
Telegram activation is implied; full broker integration and human acceptance
remain tracked in BrazikAI Issue #3. Deploy the reviewed fork SHA with text-only
features, separate DB/CODEX_HOME/cwd and synthetic worker token. Keep the prior
binary/config/database checkpoint for rollback; do not copy unrelated native
history or reset admitted offsets.

The side-effect-free `telecodex --broker-capabilities` command returns schema 1,
protocol `brazikai-broker`, batch version 1 and the audio feature flag before
loading a configuration or accessing credentials. A broker launcher must verify
this capability and a qualified binary SHA256 before activation. A legacy binary
that merely ignores unknown TOML/Update fields is not compatible.


## Каталог существующих разговоров (Issue #21)

Отдельный opt-in `telegram.conversation_catalog_v1=true` требует
`trusted_broker=true`. Capability `conversation_catalog_protocols:[1]` с
`conversation_catalog_default:0` не включает функцию автоматически.
Полный wire и ограничения — [conversation-catalog.md](conversation-catalog.md).
