# Typed dialog controls v1 — native #57 / BrazikAI #142

Кандидат протокола, opt-in `telegram.dialog_control_v1=true` требует
`trusted_broker`, `group_control_v1` и их существующие prerequisites.
`--broker-capabilities`: `dialog_control_protocols:[1]`,
`dialog_control_default:0`, `turn_settings_snapshots:[1]`. Старый профиль не
включает controls; наличие сохранённого overlay требует этот flag при restart,
чтобы не запустить задачу со старыми raw settings. Интеграция BAI, paired QA и
живая приёмка отдельно; этот документ не разрешает включение.

## Wire

Update содержит только `update_id` и `brazikai_dialog_control`:

```json
{
  "version": 1,
  "requestNonce": "00000000-0000-7000-8000-000000000057",
  "ownerId": 100,
  "actorId": 200,
  "scope": "-100:7",
  "sessionId": 2,
  "bindingEpoch": 1,
  "groupEpoch": 2,
  "threadId": "exact-native-thread-id",
  "cwd": "/synthetic/project",
  "source": {
    "realUpdateId": 500,
    "sourceReceipt": "00000000-0000-7000-8000-000000000058",
    "membershipRevision": 1,
    "receivedAt": 1797768000000,
    "expiresAt": 1797768060000
  },
  "kind": "setEffort",
  "params": {"expectedRevision": 0, "value": "high"}
}
```

Все objects строгие (`deny_unknown_fields`). `ownerId` — настроенный разрешённый
admin и creator exact session. `actorId` — настоящий небoтовый actor, отдельный
от owner; member разрешён только в bound negative group/topic. Private actor
равен owner. Root проверяет original direct command/callback, отсутствие
forwarded/caption/quote/anonymous/sender_chat/bot, живое членство, актуальную
membership revision, исходные receipt и tuple до отправки native. Native не
получает Telegram membership самостоятельно и не интерпретирует receipt как
подпись: это authenticated trusted-broker assertion. Поле не идёт в модель и не
создаёт global user/admin. `source` — millis TTL максимум 300000, real update >0,
revision >0. Поля session/epoch/thread/cwd сверяются в одной SQL transaction;
`threadId:null` допустим для ещё пустой session и проверяется через SQL IS.

Пять kinds: `readSettings`, `readModels`, `setModel`, `setEffort`, `readLimits`.
Reads: `params:{}`. Mutations: только `expectedRevision` (целое >=0) и `value`
(явный JSON null либо одна строка). Отсутствие value отличается от null.
Model должен находиться в read-only native `model/list`; null наследует native
настройку. Effort allowlist: none/minimal/low/medium/high/xhigh либо null.
Никакие slash/admin/new/link/rename/stop/review/approvals сюда не попадают.
Listen controls остаются в BAI #139/#142, вне native wire.

Ответ POST `brazikaiDialogResult`:
`{version:1,requestNonce,ownerId,actorId,scope,kind,result}` либо
`error:{code:"DIALOG_UNAVAILABLE"}` без provider stderr/account данных.
Любой распознанный typed control с disabled flag, stale/expired/source/tuple/CAS,
недопустимым actor/owner/value или смешанным envelope получает известный отказ:
ingress `handled`, без нового `undetermined`, turn failure или model dispatch.
Malformed JSON/unknown enum не декодируется как control и не становится задачей.
`result` содержит settings snapshot ниже. `readModels` добавляет
`models:[{id,displayName,isDefault}]`; `readLimits` —
`limits:{primary,secondary}` (nullable windows: usedPercent/windowMinutes/resetsAt).
Reads не запускают inference. Повтор exact nonce/request возвращает исходный
settings result; иной payload с тем же nonce либо повтор sourceReceipt с новым
nonce отклоняется. Полный result, включая models/limits metadata, сохраняется до отправки ответа;
exact nonce replay не вызывает новый RPC. Новое чтение требует новый nonce.
Root связывает response с nonce/actor/source и не показывает private tuple группе.

## SQL и эффективные настройки

`sessions.model`/`reasoning_effort` и legacy review identities не переписываются.
Generic shared immutable trigger сохранён. Только typed settings transaction
меняет `dialog_settings(settings_id PK,revision,owner_id,thread_id,cwd,model,effort)`.
Revision начинается с 0 (raw baseline), каждая accepted mutation увеличивает его
на 1; CAS проверяется до и после read-only model RPC. Изменение не сбрасывает
UNKNOWN, lane, pending question, protective pause, review budget или caseKey.

`dialog_settings_members(session_id PK,binding_epoch,thread_id,cwd,owner_id,settings_id)`
связывает overlay с exact binding. Пустые sessions не объединяются по owner/cwd.
Первый automatic native thread binding сохраняет settings identity/revision и
переводит membership на assigned thread/epoch атомарно. Qualified exclusive
transfer SAME session/thread/history сохраняет settings identity/revision/model/effort
в той же transaction при смене адреса/epoch; stale destination membership удаляется,
исторические settings/receipts сохраняются. Exact retry не перезаписывает последующие
настройки. Explicit manual rebind/new не наследует stale membership. Qualified shared link сохраняет
source settings identity/revision в обоих membership; shared owner private/group
views и existing owner model/think controls используют тот же overlay.

`dialog_control_receipts(request_nonce PK,source_receipt UNIQUE,virtual_update_id
UNIQUE,actor_id,request,result)` — audit реального actor и replay fence.
Участники не добавляются в `users`. Source and target Telegram addresses,
owner, epochs, native session, thread и cwd остаются отдельными identity полями.

## Snapshot задачи и BAI proof compatibility

`turn_settings(turn_id PK,snapshot_json,digest)` создаётся
атомарно с новым local turn. UPDATE/DELETE запрещены triggers; audit snapshot
сохраняется и после штатного удаления старого native topic/turn, поэтому FK
с каскадным удалением здесь нет. Snapshot:
`{version:1,ownerId,sessionId,scope,bindingEpoch,groupEpoch,threadId,cwd,model,
effort,settingsId,revision,digest}`. Внутренний `digest` — SHA256 canonical UTF8
JSON `{version,settingsId,revision,ownerId,threadId,cwd,model,effort}`;
SQL `digest` — SHA256 canonical всего snapshot. Это content identity, не подпись.
Shared endpoints имеют один effective digest и разные binding поля.

Runner получает frozen model/effort; изменения после local start действуют
только на следующий turn. Same-turn steer и live question answers сохраняют
parent runner. Late question continuation берёт snapshot своего parent local
turn; отсутствие legacy snapshot не разрешает угадывать settings. Snapshot
threadId может быть null на первом turn: после ThreadStarted точный thread
проверяется отдельным existing binding proof, snapshot не переписывается.

BAI #142 читает exact native `turn_settings` по local turn и связывает signed
claim-side dispatch sidecar с receipt/thread/turn и обоими digest, до provider
RPC. Queued material остаётся model-agnostic до local start. RPC model/effort
сверяется с frozen snapshot; null/default сохраняет существующий correlated
thread/resume ReviewResumeTracker, `turn/start.model` не доказывает сам себя.
BAI review settingsV2 связывает current revision до provider ACK и frozen turn
после ACK; будущая overlay mutation не отменяет accepted/terminal review.
V1 verifier genuine completedreview41, его raw sessions identity и исторические
proofs сохраняются. Revision не входит в caseKey/budget и не разрешает повтор
already attempted review. Signed sidecar/reviewV2 — paired BAI implementation,
не утверждение о наличии этих BAI hooks в native PR.

## Локальная квалификация

```sh
cargo fmt --all --check
cargo test --locked --no-default-features
cargo clippy --locked --no-default-features --all-targets -- -D warnings
cargo build --locked --no-default-features
python3 tests/shared_dialog_io.py /absolute/path/to/telecodex
python3 tests/shared_dialog_io.py /absolute/path/to/telecodex --dialog-controls
python3 tests/shared_dialog_io.py /absolute/path/to/telecodex --exclusive-transfer
```

SQLite проверяет strict enums/fields/expiry, CAS rollback/replay, stale binding,
раздельные empty sessions, first binding/restart, null поверх сохранённого legacy
model, immutable parent snapshot и общий owner/member overlay при UNKNOWN.
HTTP fixture использует настоящий native процесс/SQLite и synthetic App Server:
read/list/limits без inference, полный response replay без RPC, private/group
settings, смена до ACK без изменения active snapshot, новые settings следующего
turn, same-address steer, существующие owner commands, output адреса и defaultOFF.
Новые BAI signed sidecar/reviewV2 и owner/member Telegram acceptance остаются
отдельными обязательными paired checks.

Дополнительный `--exclusive-transfer` journey проверяет owner typed перенос
SAME session/thread/history: settings identity/revision/model/effort сохраняются,
заменённый пустой target теряет только stale membership, поздние controls обоих
прежних адресов отклоняются, следующий group turn использует прежние settings,
а exact transfer retry сохраняет последующую смену effort. SQLite дополнительно
проверяет rollback всей операции, title provenance, restart и reset при explicit new/rebind.
