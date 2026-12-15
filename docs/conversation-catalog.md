# Каталог существующих разговоров — protocol 1

Реализация Issue #21, dependency BrazikAI #10. Только отдельно аутентифицированный
trusted broker с loopback api_base; никаких новых HTTP/control servers и model
turns для чтения или attach. Обычный Telegram ingress не получает эту authority.
Capability CLI: `conversation_catalog_protocols:[1]`, `conversation_catalog_default:0`.

Подготовленный worker config:

```toml
[telegram]
trusted_broker = true
conversation_catalog_v1 = true
conversation_catalog_provider = "codex" # либо chatgpt; не cosmetic activity_provider
conversation_catalog_attach_released = false
conversation_catalog_source_cwd_aliases = []
```

`attach_released` меняется только после явного operator checkpoint: source writer
остановлен/idle и освобождён, root подготовил destination worker/project. Это
операторское условие активации, не доказательство отсутствия всех внешних writers.
Сегодня активация/запуск моста и перенос текущего диалога запрещены; build не меняет
это ограничение. Для будущего переключения нужны drain/checkpoint/smoke/rollback.
При `question_retention_v1` attach внешних threads возвращает `unsupported`: OWN
происхождение и provider epoch не подделываются.

## Wire

Virtual Update содержит `message` anchor с configured startup admin (allowed
Admin), chat/topic и пустым текстом, плюс:

```json
{"brazikai_conversation_control":{"version":1,"requestNonce":"root-nonce","scope":"100:7","kind":"list","params":{"limit":8}}}
```

Scope равен `chat_id:message_thread_id` (0 без topic). Запрещены mixed
batch/callback/question proof. Типизированный control обрабатывается перед
commands/questions/prompts, не может перейти в обычный model input. Root создаёт
nonce/PENDING request, проверяет свой owner/worker/scope и удаляет внешние real
Telegram fields, пытающиеся выдать себя за control. Native доверяет только
сконфигурированному broker и проверяет admin/scope/version/params.

Ответ — virtual Telegram `brazikaiConversationResult`, никогда public sendMessage:

```json
{"version":1,"requestNonce":"root-nonce","scope":"100:7","kind":"list","result":{"data":[],"nextCursor":null}}
```

Ошибки операции: `error:{code:"CONVERSATION_UNAVAILABLE"}` без provider stderr.
Ошибки authority отвергаются до provider I/O, без ответа в публичный чат.
Broker должен ответить `{ok:true,result:true}`; uncertain result delivery не
повторяет model/provider turn. Повторный attach того же ID сохраняет epoch.

- `list {cursor?,limit?:1..8}` → `data:[{id,title,updatedAt(ms),cwd?,targetCwd,
  projectId?,status:idle|busy|unknown,canAttach}],nextCursor?`.
- `history {id,before?,limit?:1..6}` → `data:[{id,role:user|assistant,text,
  unavailableAttachments}],previousCursor?,complete,partial`.
- `attach {id}` → `{id,scope,status:attached|busy|unknown|unsupported}`.

Optional metadata/cursors могут быть null. Только полный UUID, никаких prefixes,
latest или произвольных commands/paths. Native AppServer 0.177.1: thread/list с
currentAccountOnly, explicit sourceKinds cli/vscode/exec/appServer, updated_at desc,
bounded cursor и cwd; точный ID дополнительно проверяется includedThreadIds:[id],
затем thread/read includeTurns:false. Чтение истории — thread/turns/list full,
последние три turns, reverse в chronological order, затем последние <=6 public
user/assistant items. Reasoning/tools/hooks и moderated assistant content
не возвращаются. Media URL/path не передаются, вложения отмечаются unavailable.
Текст <=4000 Unicode characters/item, <=12000/page (<=24000 UTF-16 units).
Truncated items/turns — partial:true, complete:false; это явно ограниченный excerpt,
не обещание полного архива. previousCursor ведёт к более ранним turns. Ни read,
ни list не создают native session и не вызывают resume/history injection.

## Attach и provenance

`notLoaded` остаётся status unknown, но canAttach=true после operator checkpoint:
отсутствие model loading не означает busy или exclusive ownership. Active и
systemError held. SQLite проверяет owner, busy/running, queued/undetermined input,
повторное binding того же ID и duplicate binding во всех chats. Binding/epoch
пишутся одной транзакцией; exact-ID marker запрещает auto_attach_latest_history
незаметно переключить выбранный разговор. Следующий prompt вызывает только
thread/resume выбранного ID; ошибка или другой ID не вызывает thread/start/fork.

Codex требует точный source cwd либо один из root-configured aliases (<=16
абсолютных paths). Aliases предназначены для restored Mac→VPS metadata, не
переписывают source history; targetCwd — worker execution location, следующий
resume использует текущий target cwd. BAI project placement задаёт root mapping.

ChatGPT выбирается отдельным provider enum в worker config. Удалённый conversation
может не иметь cwd/project: это unknown placement, не доказательство project
ownership. Только в этом режиме missing cwd допустим; другой известный cwd всё
равно требует configured alias. Явный attach вызывает adapter thread/resume с
excludeTurns:true для durable adoption существующего remote ID без send, проверяет
тот же returned ID и только затем фиксирует native binding. Remote projectId не
равен BAI projectId. Привязка tenant/account и реальный remote history остаются
обязанностью квалифицированного provider adapter.

## Проверки и ограничения

`cargo test --locked --no-default-features`, fmt/clippy и существующий synthetic
loopback HTTP/WebSocket/SQLite fixture `tests/questions_io.py` modes
catalog_roundtrip/catalog_alias/catalog_resume_error/catalog_chatgpt. Это fixtures,
не живая приёмка владельца. Реальные auth/history/model/Telegram poller не нужны.
Независимый QA/CI привязываются к exact HEAD; build не доказывает интеграцию в BAI
или production/VPS activation. Требуются совместный BAI fixture и будущая личная
приёмка в разрешённом окне.
