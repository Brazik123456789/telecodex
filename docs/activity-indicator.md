# Compact native activity in Telegram

Integration prerequisite: this companion targets the native proxy, durable
ingress journal and owner-local token-file configuration proposed in
[Headcrab/telecodex #15](https://github.com/Headcrab/telecodex/pull/15).
The existing upstream baseline alone has not been qualified for these contracts.
This separate proposal contains only the observer, its documentation and tests;
merge or adapt the native transport prerequisite before activating it.

The optional `scripts/activity_indicator.py` observer maintains one silent,
editable activity message per authorized Telegram topic. It works with turns
already running, including CLI continuations of the topic's bound native thread.
Starting it does not restart Telecodex or the native daemon. The main bridge
remains the only Telegram update consumer.

A single silent message is maintained per topic and edited in place while
there are no new exchanges. If a human message, slash command or assistant
response follows the card, the observer removes its old card. After the next
thirty seconds of silence it posts the current status at the bottom of the
conversation. Subsequent updates edit that new card until another exchange.
The message appears when native work is active and
thirty seconds have passed since the last human/assistant exchange. It updates at most every thirty seconds
and summarizes elapsed time, outstanding native tool calls, active child agents
and native approval/input waits. Silent ordinary work also shows `Working`:
native activity does not guarantee Telegram typing, and the Bot API does not
expose typing visibility for this observer to query. Recent exchanges keep the
conversation clean; reasoning and changing tool identities do not reset the
silence grace. Completed final answers still retire the indicator unless actual
pending work remains.

The line also shows the available weekly allowance from native
`account/rateLimits/read`, cached for sixty seconds. The weekly window is
identified by its seven-day duration; the Codex bucket is preferred when multiple
buckets are returned. Missing or unavailable quota is shown as `weekly n/a` rather
than guessed. This read starts no inference.
The same weekly window's native `resetsAt` supplies a compact countdown, such as
`weekly 78% available · reset in 2d 3h`, in both the indicator and `/status`.
The countdown is recalculated from the cached reset timestamp whenever displayed;
it needs no additional quota requests. Missing reset metadata shows `reset n/a`.

There is no redundant `updated` clock in the message. A new exchange
replaces the previous indicator with a silent message after that exchange,
so editing an older message does not leave all subsequent requests hidden above
the conversation. Completed native final answers end the visible request even
when steering keeps the outer native task open. Pending tools, child agents and
native approval/input waits still keep the indicator active.

With explicit `--status-requests` opt-in, plain `/status` receives a compact
activity/quota response in addition to the bridge's existing session details.
While work is active it creates or immediately edits the same live indicator;
repeated commands do not leave separate frozen `Working` replies. An explicitly
requested indicator continues updating every thirty seconds while it is the
last message and is removed when its work ends. Subsequent exchanges retire it
and restore the automatic thirty-second silence grace. Idle and unavailable results remain ordinary
snapshots. A stored native thread reported as `notLoaded` is idle,
not a connection failure; linked active children still take precedence. A separate command reader checks the existing journal
every 250 ms and replies from the most recent activity/quota snapshot, without
waiting for the eight-second native observation sweep or making a new native
request. Native snapshots older than twenty seconds are reported as unconfirmed
with quota unavailable. Each reply revalidates its current native binding and
authorized creator. The observer projects only routing metadata for new,
successfully handled `/status` commands from the bridge's durable ingress
journal. It checks sender authorization and the current authorized topic binding.
Activation does not reply to old commands. Requests older than two minutes are
ignored, and bounded private attempt receipts prevent replay after restart or
ambiguous delivery. A rejected/uncertain supplemental reply can be requested
again with a new `/status`. The main bridge remains the sole update consumer;
no command changes the input journal or starts a model turn.

Completed assistant messages are never edited or deleted. The observer removes its own message when
native work and tracked child work end and foreground delivery is no longer
running. If deletion is unavailable, it marks that message inactive.

The observer uses only `initialize`, metadata-only `thread/read` and
`account/rateLimits/read` on the existing Codex App Server proxy. It reads the
bridge SQLite database and native index in
read-only mode, selecting only topic bindings whose creator remains allowed.
Linked rollout metadata supplies tool correlation and child references; native
`SubAgentActivity.interacted` events re-register resumed children, and async
question messages do not mark continuing native work completed. Native
index ancestry must link a referenced child back to the selected parent before
its status is read. Native status reads establish current parent/child activity. No model inference, native
turn/resume/steer, Telegram polling, Matrix operation or history import occurs.
Raw commands, arguments, output, prompts, paths and agent identities never enter
status text or logs. The native `sessions` root and first rollout metadata must
match the selected binding. Initial reads are bounded to four MiB per linked file,
then consume new records incrementally. At most 32 reported child threads are
checked per parent. This version targets the native `state_5.sqlite` index and
rollout metadata verified with Codex 0.160.0; probe other versions before adoption.

Python 3.11+ and a POSIX host are required. Reuse the bridge's existing local
configuration, HOME, CODEX_HOME and executable. Its token must be an owner-only
regular file; this observer currently supports `telegram.bot_token_file`.

```text
python3 -B scripts/activity_indicator.py --config /absolute/local/config.toml --state-dir /absolute/private/activity-state --probe
python3 -B scripts/activity_indicator.py --config /absolute/local/config.toml --state-dir /absolute/private/activity-state --status-requests
```

The probe reads native status but never reads a bot token or contacts Telegram.
Normal activation requires the human's authorization to show activity on that
bot. Use a private state directory with mode 0700. One observer holds a local
process lock. An optional owner-local service may manage it alongside the existing
human listener; installing a skill alone must not activate it.

Topics do not need manual subscription. Each polling pass reads the bridge's
current session bindings and allowed creators. A new topic joins observation
when its native Codex thread is bound; it is not observable before that binding.
The scope is this configured bot/database, not other bots on the host.

For a systemd deployment, give the listener a `Wants=` dependency on the observer
and give the observer `After=` and `PartOf=` dependencies on the listener. Use
the actual local unit names; `systemctl --user add-wants LISTENER OBSERVER`
can create the startup dependency. `After=` alone only orders startup and
`PartOf=` alone does not start the observer after separate listener stop/start
operations. Verify both services are active after an executable cutover.

`health.json` reports connection health and aggregate topic/publication counts.
`messages.json` privately tracks only the observer's message receipts, correlation
and retry timing. `retirements.json` retains at most 32 topic cleanup outcomes,
distinguishing confirmed deletion, an already absent message and an inactive
fallback. `status-requests.json` bounds supplemental command attempt receipts.
After an abrupt restart, activity message IDs are reused instead
of sending duplicates. A graceful stop cleans up the observer's own messages.
An ambiguous initial send is never automatically repeated for the same native
turn. Explicit rate-limit rejection permits a delayed retry. Disconnects replace
existing live claims with an unconfirmed-connection warning. An abrupt
kill may leave an old activity message until restart; it cannot promise immediate
cleanup without a running observer. Stop the observer to roll back; preserve its
state for cleanup and leave the bridge, input journal and polling offset intact.

Qualification: `python3 -B tests/activity_io.py` exercises actual HTTP delivery,
ambiguous sends, persistent message reuse, topic receipt binding, cleanup,
rate-limit retry, incremental native records and SQLite read-only access. The
tests also cover final-answer cleanup while an outer task remains active, new
request positioning, authorized `/status` routing and no replay after restart.
The tests include quiet ordinary work, changing tool identities, source-binding
replacement, unloaded idle sessions, stale snapshots and a fast command reply while native observation
is not running. Real HTTP regressions also exercise shared manual/automatic
message reuse, concurrent publication, requested-card cleanup and retry deadlines.
They also cover same-turn relocation after assistant responses and slash commands,
child reactivation after a final answer and async question continuations.
The native probe establishes live attachment without inference. These are separate
from a real Telegram receipt and the human's observation of the interface.

Source comparison and owning task: [Telecodex #11](https://github.com/AlterMundi/telecodex/issues/11),
within [the convergence pilot](https://github.com/AlterMundi/daimon-matrix/issues/262).

An explicitly configured `--pending-update-record FILE` adds a finite bot
update wait to its recorded topic. The owner-only producer receipt must identify
the topic, live worker, wait reason, blockers, heartbeat and deadline. Fresh
receipts show what blocks the update and the remaining deadline; stale or dead
workers show uncertainty, never fabricated progress. This deadline is a maximum
wait, not a scheduled wakeup. Native activity and external update work are shown
as separate lines. No receipt means no inferred external task. Existing quiet
grace, card relocation and completion cleanup still apply.

## Встроенный индикатор turn (BrazikAI Issue37 / fork Issue7)

Новый opt-in `[telegram] activity_indicator = true` использует существующие
Runner/Store/turn callbacks; отдельный observer, proxy или Telegram poller не нужен.
Не запускайте старый optional observer одновременно с этим режимом.

С начала подготовки (Preparing) отдельное временное сообщение показывает тот же
fixed trusted HTML, что и Running после подтверждённого ACK native turn
(fork Issue31 / BrazikAI114). Внутренние фазы различаются: индикатор означает
обработку, а не подтверждение получения моделью. Реальная транскрипция имеет
отдельный статичный статус. Preparing и Running показывают только
`<tg-emoji emoji-id="5240044552785515211">💬</tg-emoji>` с `parse_mode=HTML`
(fork Issue27 / BrazikAI110 исправляет ошибочный Unicode-only выбор Issue25/108).
Это исходный синий animated custom emoji: root подтвердил `is_animated=true` и
точную custom_emoji entity в direct Bot API smoke квалифицированного личного бота.
Ответ Telegram содержит plain `💬` и entity, а не исходный HTML; receipt не требует
равенства этих строк. Неизменные ticks и переход Preparing → Running не отправляют edits; bounded
reanchor после commentary и cleanup сохраняются. Первый tick запускается сразу
в существующей фоновой задаче: ожидание косметического HTTP не задерживает
подготовку/запуск provider. Stop отменяет только ожидание до HTTP; после dispatch
сохраняются receipt/UNKNOWN и cleanup перед final, без повторного send. Unicode внутри тега — fallback отображения,
не обход Bot API прав: нужен Fragment-qualified bot либо разрешённые direct
private/group/supergroup сообщения бота с Premium у owner. Никаких покупок;
UNKNOWN send не повторяется ради fallback. Реальная визуальная приёмка отдельно.
`sendMessageDraft` не выбран:
его Thinking UI ограничен private chat, не даёт общего для групп durable ID и
подтверждённого немедленного удаления. Answer draft и activity не конкурируют.

`activity_provider = "codex" | "chatgpt" | "claude"` и
`activity_host = "local" | "server"` — metadata квалифицированного runtime adapter.
По умолчанию Codex/local. Это подписи, не реализация новых providers: BrazikAI launcher
по-прежнему допускает только квалифицированный Codex. Cloud target не принимается.
Ожидание question/approval статично и не означает работу модели. Structured native
idle/notLoaded дают отдельные paused/UNKNOWN статусы; неизвестный тип не анимируется. Очередь/held batch,
пауза и активная долговременная цель сами по себе не запускают spinner; он принадлежит
конкретному foreground turn. Неизвестный исход не возобновляет turn.

После commentary или принятого сообщения scope помечается dirty. Не чаще одного раза
в 18 секунд старый известный anchor удаляется и новый создаётся внизу; чужие сообщения
не удаляются. Абсолютное always-last положение Telegram не гарантирует. Completed
commentary остаётся самостоятельным сообщением. Если native сообщает final phase
в item/started, activity удаляется до первого final delta. При неизвестной фазе
дельты буферизуются до completed item; completed commentary публикуется целиком,
подтверждённый final — после cleanup. Error/cancel/finish также останавливают timer.
Режим без activity сохраняет прежний streaming/draft контракт.

IDs и send intent хранятся в `activity_messages` с turn/chat/topic scope. UI cleanup
использует только собственный receipt; broker дополнительно проверяет worker и topic.
Startup удаляет известные остатки или заменяет их статичным UNKNOWN; никакого replay
provider. Неизвестный send без ID нельзя гарантированно удалить: автоматической
повторной отправки нет, сохраняются ограничения underlying unknown fencing. Terminal cleanup
bounded (6 секунд суммарно на mutex и delete/fallback); отказ удаления получает попытку статичного terminal edit и не подавляет final. Неудачный известный
cleanup receipt остаётся для следующего startup. После отказа transport spinner не
обновляется; уже доставленная последняя рамка статична. Это best-effort deletion,
не обещание удаления при недоступном Telegram.


### Activity deadline: local queue and HTTP (fork Issue11)

Для activity initial send и running edit local limiter ожидание отделено от
transport: максимум 30 секунд известного pre-HTTP ожидания, затем максимум
6 секунд HTTP/receipt. Общие per-chat/global rate limits не меняются. Только
после разрешения limiter синхронный callback durably фиксирует send intent,
после него выполняется единственный HTTP request. `NotDispatched` означает,
что HTTP не начинался; dispatched error считается UNKNOWN, кроме явно
подтверждённого rate-limit rejection по прежнему контракту. Uncertain Send
автоматически не повторяется. Исчерпанное локальное ожидание останавливает
этот UI без фиктивной отправки или продления provider work.

Owner stop передаётся до первого await `Activity::start`: отмена известной
очереди не ждёт создания handle и не записывает intent/не вызывает HTTP.
Provider future после такой отмены не запускается; обычный terminal cleanup
сохраняется. Phase updates не ждут mutex сетевого tick. Terminal stop сначала
отменяет queued UI/timer и помечает phase stopped, затем имеет **общий** budget
6 секунд на mutex и cleanup, включая fallback. Поэтому queued tick не держит
final за 30-секундным ожиданием. Уже возможный HTTP write остаётся uncertain;
известные/неопределённые receipts сохраняются для scoped startup cleanup,
никакого provider replay. При transport failure невозможно обещать мгновенное
удаление сообщения без полученного ID.

Synthetic qualification включает обычный preceding outbound → queued activity,
known queue timeout/cancel без callback/HTTP, dispatched error без retry,
stop queued tick и owner stop до возврата initial handle; существующие
cleanup/final/receipt-scope tests сохраняются. Это не live Telegram приёмка.

Phase рендерится повторно **после** local permit, непосредственно перед intent/HTTP,
как для initial send, так и для edit. Pre-wait preview используется только для
пропуска неизменного статуса; `last_text` хранит реально отправленный текст.
Поэтому queued Running не публикуется позднее как running custom emoji, если к permit
runtime уже перешёл в Waiting/Paused/UNKNOWN. Очередной stop всё так же отменяет
положительно pre-HTTP вызов, без retry после неопределённой отправки.


### Bounded cleanup priority (fork Issue14 / BrazikAI60)

Before cancelling an activity or waiting for its mutex, the owner registers a
per-chat cleanup lease in the existing outbound limiter. Leases are FIFO within
the chat and expire after the same **total six-second stop budget**. Until the
first lease is released or expires, ordinary/cosmetic callers of that chat cannot
consume its cleanup opportunity. Other chats remain eligible under the global
limiter. Every admitted request still consumes the unchanged 40ms global and
3500ms group (1000ms private) rate interval; priority does not create free slots
or bypass Telegram rejection/backoff. The scheduling mutex protects only short
in-memory decisions, never network IO. Waiters sleep on notify/deadline; dropping
or cancelling a lease wakes them and leaves no permanent priority reservation.

Only internal own-activity delete/static fallback use this class. Their single
HTTP/receipt attempt shares the lease's remaining budget; an expired/foreign
lease is positively NotDispatched. A possible write remains uncertain and is
never retried. Known cleanup receipts remain available for startup reconciliation
on failure. Initial/current-phase/callback guards are unchanged. Cosmetic
reanchor deletion now uses the cancellable activity queue so a known pre-HTTP
reanchor cannot monopolize the stop mutex; an uncertain delete never creates a
replacement. Final publication and the original cleanup-failure fallback remain.

The previous free-for-all acquire allowed another topic's outbound request to
win the next group slot, with the following slot outside the six-second cleanup
budget. This source scheduling gap is addressed here. The exact boundary of the
older trace-free CI any-delete failures remains UNKNOWN; they are not relabelled
as flaky or erased by a later passing run. BrazikAI60 captures bounded sanitized
lifecycle diagnostics before assertions on every normal fixture run. Ordinary
unit/loopback qualification covers FIFO/pacing, lease drop/cancellation/expiry,
no HTTP before permit, queued reanchor stop, own receipts, failure/final and
startup cleanup. This is offline qualification, not live Telegram acceptance.


Qualified initial/reanchor activity Send has a separate opt-in private protocol:
[activity-send-v1.md](activity-send-v1.md). It retains per-operation uncertainty
independently of current UI pointers. Paired BrazikAI cosmetic-ledger integration
and final delivery qualification remain a separate gate; generic UNKNOWN is not
relaxed by this native capability.


### Необязательные лимиты вне пути запуска (#31 / BrazikAI114)

Turn использует только свежий (60s) кэш снимка лимитов; при cache miss запускает
single-flight обновление через `spawn_blocking`, не ожидая сканирования истории
перед native/provider start. Отсутствие снимка или ошибка тоже кэшируются на 60s
для фонового UI, без retry storm. Поэтому первый turn после cache miss может не
показывать снимок лимитов; Fast warning сохраняется независимо от кэша. Явная
команда `/limits` сохраняет lookup при отсутствии свежего снимка. Это только
информационный UI, не обход авторизации, quota или provider ACK.


### Принятое уточнение: ранний перенос (#35 / BrazikAI118)

Только успешный provider ACK активного steer и durable `accept_update_steer`
будят ActivityHandle того же local turn. Trusted urgent signal coalesced, перенос
разрешён после минимального возраста anchor 4s и ближайшего tick/wakeup, с прежним
HTTP rate/backoff. Generic ingress dirty до auth не даёт urgent proof (18s). Confirmed scoped
commentary publication после successful permanent flush тоже даёт urgent4s. После uncertain Delete replacement не создаётся;
stop/final cancellation, own topic/SendV1 и waiting/paused/unknown фазы сохранены.
49 signals до обработки объединяются в один перенос, не 49 новых markers.


### Final item не равен завершению turn

Activity-enabled mode сохраняет marker во время FinalAnswerStarted/deltas;
final deltas буферизуются до completed item. Перед публикацией completed final
выполняется bounded cleanup текущего anchor. Это suspend segment, а не
permanent stop всего turn: последующая exact-scoped reasoning/command/commentary/
final composition/active-status либо accepted owner ACK разрешает controlled
rearm с новым IO token и own Send receipt того же local turn. Продолжение во
время publication ждёт границы confirmed final publication. Waiting truth
сохраняется. Terminal/cancel latch необратим, stale/missing/foreign scope и
unknown cleanup не разрешают rearm. Activity-disabled streaming сохранён.
