# Telegram renderer foundation — Issue #19

Обычный Markdown обоих provider путей (Codex и ChatGPT через общий native turn sink) разбирается `pulldown-cmark =0.13.6`, затем семантические spans преобразуются только в разрешённый Telegram HTML. Исходный HTML экранируется, HTTP/HTTPS/tg/mailto ссылки проверяются как URL; локальные/неподдерживаемые ссылки остаются читаемым текстом с destination. Заголовки становятся bold, списки — текстовыми списками, blockquote не вкладываются друг в друга. Literal символы внутри inline/fenced code сохраняются.

`render_markdown_chunks` считает видимый текст в UTF16 и разбивает до 4096 units, закрывая/открывая форматирование в каждом chunk. Grapheme boundaries используются через `unicode-segmentation =1.12.0`; патологический grapheme длиннее лимита разбивается только по Unicode codepoints с сохранением текста. Ссылка помещается целиком; слишком длинный label либо label с inline code получает читаемый fallback без link entity. Длинный code сохраняет язык и всё содержимое во всех chunks. CommonMark незавершённые inline markers остаются читаемыми; незакрытый fence становится code до конца доступного текста.

Final send/edit, streaming preview/draft и Markdown status/helper используют этот renderer. Literal question/status splitting считает UTF16. Existing delivered IDs, retry_after, ownership, terminal states, proof/hash и broker API не менялись. JS broker не перепарсивает сформированный HTML; pairing и exact source pin — в BrazikAI #24.

Local unit/fmt/clippy/build и synthetic I/O не означают live Telegram/model/visual приёмку. Полная унификация service templates/locales, native question styling, caption-specific limits, reply/quote origin mapping и stage2 broadcasts остаются отдельным scope.
