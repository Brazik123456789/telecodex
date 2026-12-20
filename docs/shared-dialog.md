# Один Codex thread в личке и группе (протокол 1)

Issue #51, парная BrazikAI #136. Это native candidate для личного этапа 1;
локальные fixtures не означают живую Telegram приёмку.

Существующий private owner scope и пустой, уже привязанный group/topic scope
сохраняют отдельные sessions и ключи. Квалифицированная owner-only операция
добавляет второе membership SAME provider thread/history/cwd. Coordinator source
может иметь topic 0: его логический ключ остаётся прежним. Приватность Telegram
доставки не изолирует содержимое общей истории от следующих ответов модели.

## Wire contract

`--brazikai-capabilities` объявляет `shared_dialog_protocols:[1]` и
`shared_dialog_default:0`. Используются существующие trusted broker,
`group_control_v1` и prepared material gates. Функция включается только явным
link; обычные attach/use не получают исключения из duplicate guard.

В `brazikai_group_control` версии 1 добавлены:

- `linkShared`: `params` содержит UUID `linkId`, `sourceScope`, `targetScope`,
  `expectedSessionId`, `expectedBindingEpoch`, `expectedTargetSessionId`,
  `expectedTargetBindingEpoch`, `expectedGroupEpoch`, `expectedThreadId`,
  `expectedCwd`. Source — private chat владельца; target — существующий пустой
  bound group/topic того же владельца и cwd. Все значения, отсутствие конфликтов,
  pending/UNKNOWN input, активных turns и незавершённых вопросов проверяются
  повторно в одной SQLite transaction. Target наследует настройки source.
- `sharedStatus`: UUID `linkId`; возвращает тот же immutable receipt либо
  `{linkId,status:"absent"}`. Другой owner не получает receipt.
- `sharedSession`: `scope`; возвращает receipt с `laneStatus`
  (`idle`/`busy`/`unknown`), nullable `initiatingSessionId` и `initiatingScope`,
  либо `{status:"absent"}`. Эти поля доступны только trusted owner control;
  они не являются текстом ответа участнику группы.

Receipt: `status:"linked"`, `linkId`, `ownerId`, `sourceScope`, `targetScope`,
`sourceSessionId`, `targetSessionId`, `sourceBindingEpoch`, `targetBindingEpoch`,
`groupEpoch`, `threadId`, `cwd`. Source epoch неизменен; target binding и group
binding epoch увеличиваются на 1. Повтор exact identity с новым request nonce
возвращает исходный receipt; изменённая identity того же ID отклоняется.

## Durable execution lane и адрес доставки

`shared_dialog_links` хранит exact membership и одну lane. Таблица
`shared_dialog_claims` сохраняет ingress update, session, instance и исход claim.
Приём задачи атомарно захватывает lane до подготовки, steer, enqueue и provider
ACK; отдельные `sessions.busy` не служат общей блокировкой. Same-address steer
сохраняется. Opposite-address задача получает короткий busy без steer, queue,
provider-вызова и автоматического повтора; ingress фиксируется как `handled`,
без turn и claim, что является определённым отказом до dispatch.

Lane не освобождается по одному provider terminal или сбросу busy. Нужны
завершение публикации, известные исходы claims и отсутствие pending вопросов.
Unknown steer/ответ/доставка и рестарт сохраняют fence; автоматический replay
отсутствует. Статус link после рестарта читается без model-вызова. В версии 1
нет операции снятия execution UNKNOWN: сверка и восстановление остаются отдельным
операторским действием. Поздняя запись старого turn не освобождает successor.

Каждый turn продолжает использовать свою initiating session.key для текста,
вопросов, activity, файлов и завершения. Approvals проверяют тот же адрес.
Missing topic сохраняет membership и возвращает ошибку, без base-chat fallback.
Автоматические forum sync/dedup/cleanup пропускают linked sessions.

Изменение/new/clear/use/attach/transfer/rebind/unlink/settings для связанных
sessions пока unsupported до mutation. Opt-in [typed dialog controls v1](dialog-controls-v1.md) отдельно разрешает
только согласованные model/effort overlay без изменения immutable session;
остальные перечисленные mutations остаются unsupported.
Read-only metadata и `/stop` своего
адреса сохраняются. Stop другого входа не отменяет активную задачу; после точного
terminal и transport quiescence withdrawal note передаётся следующему новому turn
через explicit shared membership, включая смену входа. Участник группы остаётся
actual author с отдельным immutable grant; глобальный user/admin не создаётся.

## Проверки

```sh
CARGO_TARGET_DIR=/path/to/shared-target cargo test --locked --no-default-features
CARGO_TARGET_DIR=/path/to/shared-target cargo clippy --locked --no-default-features --all-targets -- -D warnings
cargo fmt --all --check
python3 tests/shared_dialog_io.py /absolute/path/to/telecodex
```

SQLite tests проверяют identity/idle negatives, concurrent claims до ACK,
terminal publication, поздний finish, restart/UNKNOWN, questions, duplicate и
mutation guards, cross-address stop barrier. HTTP fixture использует настоящий
native процесс и SQLite с синтетическим App Server: private→group→private SAME
thread, pre-ACK/terminal busy, same-address steer и адресный output. Полная парная
проверка root/native и живое включение выполняются отдельно.
