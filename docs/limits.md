# Read-only лимиты Codex (#33 / BrazikAI116)

`/limits` читает `account/rateLimits/read` без `thread/start`, `turn/start` или
изменения выбранного диалога. Команда доступна и при активной работе.
Длительность берётся из `windowDurationMins`/`window_minutes`, а не позиции
primary/secondary: 10080 минут — 7 дней даже при единственном primary. Ответ
показывает `100 - usedPercent`, время сброса с часовым поясом и источник/время
API чтения. Отсутствующие окно, процент или сброс отмечаются неизвестными;
произвольные plan/credits metadata и raw provider errors не выводятся.

При отсутствии/ошибке API читается резервная локальная история Codex через
`spawn_blocking`. Ответ явно указывает локальный источник, timestamp наблюдения
или неизвестную дату и возможность устаревания. Нет снимка — понятный ответ без
выдуманного процента. Текущий turn cache/single-flight refresh и Fast warning
не меняются. Реальные account/Bot API smoke и deployment выполняет координатор;
fixtures не являются живой приёмкой.
