# Подготовленные материалы: steer v1

Issue #29: opt-in `telegram.prepared_material_steer_v1 = true` требует trusted
loopback broker и запрещён с OWN question retention. По умолчанию выключен;
`--broker-capabilities` объявляет `prepared_material_steer_protocols: [1]`,
`prepared_material_steer_default: 0`. Материал остаётся material-only: команды,
questions, callbacks и approvals не получают полномочий из marker.

Отдельная eligibility ветка принимает только один точный opaque marker в одном
batch с совпадающим anchor. Передаётся полный material prompt через существующий
text `CodexSteerRequest`; файлы здесь не скачиваются и не раскрываются. Broker
обязан проверить подпись manifest, exact incoming update в состоянии steering,
owner/topic/session/active turn и expected provider turn до provider IO.

Idle использует прежний start; доказанный no-IO/rejection позволяет очередь.
Accepted ACK связывает вход с текущим turn, не означает завершения материала.
Timeout, потерянный/неправильный ACK и restart сохраняют undetermined без replay.
Существующий `result.turnId` должен точно совпасть с expectedTurnId.

Автотесты используют synthetic fixtures. Они не являются живой приёмкой Telegram
или разрешением на runtime restart. Парная qualification со shim BrazikAI #112
требуется до активации; OWN/epoch/pool этим контрактом не квалифицированы.
