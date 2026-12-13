# hermes-telegram-sticky-ack

**Язык / Language:** [Русский](#hermes-telegram-sticky-ack) · [English](#english)

User-плагин для [Hermes Agent](https://github.com/NousResearch/hermes-agent): «липкая» реакция-подтверждение 👀 в Telegram.

## Зачем

Встроенный Telegram-адаптер Hermes ставит на входящее сообщение реакцию 👀 («увидел, обрабатываю»), а после успешного ответа меняет её на 👍. На практике 👀 читается как более естественный маркер «принято в работу», и менять его на что-то ещё не хочется. Плагин оставляет 👀 на месте после успешного хода.

## Что делает

- ✅ Успешный ответ → реакция 👀 **остаётся** на сообщении пользователя (по умолчанию адаптер сменил бы её на 👍)
- ❌ Ошибка → 👎 (как и раньше)
- 🛑 Отмена (`/stop`) → реакция снимается (как и раньше)
- Переживает перезапуск гейтвея, hot-reload плагинов и `reconcile-platforms` — «self-healing» обёртка на consumer переустанавливает патч при первой же отправке после любой пересборки адаптера
- Пишет marker-файл с состоянием и `pid=`, чтобы было чем проверить, что патч действительно применён гейтвеем (а не отдельным CLI-процессом)

## Как работает

Патчит класс `TelegramAdapter` живого адаптера (duck-type поиск по `sys.modules`, без правки upstream-кода): обходит все копии класса (реальный пакет `plugins.*` и namespaced `hermes_plugins.*`, дедуп по identity) и добавляет ленивый backstop через обёртку `GatewayStreamConsumer._send_or_edit`. Retry при старте — и через event loop (`ctx.spawn_task`), и через daemon-thread, если event loop ещё не запущен (boot-гонка).

## Установка

1. Скопировать репозиторий в каталог плагинов Hermes, например `/opt/data/plugins/telegram-sticky-ack/`
2. `hermes plugins enable telegram-sticky-ack` (или перезапуск гейтвея)
3. Проверить: в логе гейтвея появляется строка плагина, marker-файл содержит `applied` и совпадающий `pid=`

Откат: `hermes plugins disable telegram-sticky-ack`.

## Конфигурация

Не требуется. Зависит от `platforms.telegram.extra.reactions = true` в config.yaml (штатная настройка Hermes).

## Версия

v1.2.2 — см. подробную историю версий в docstring `__init__.py` (boot-survival, reconcile-survival, retry-contract fixes).

---

# English

User plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent): a "sticky" 👀 ack reaction for Telegram.

## Why

The bundled Telegram adapter puts 👀 on the user's incoming message ("seen, working on it"), then swaps it for 👍 after a successful turn. In practice 👀 reads as the more natural "picked up" marker, and there is no reason to replace it. The plugin keeps 👀 in place after a successful turn.

## What it does

- ✅ Successful reply → 👀 **stays** on the user's message (the bundled adapter would swap it for 👍)
- ❌ Failure → 👎 (unchanged)
- 🛑 Cancel (`/stop`) → reaction cleared (unchanged)
- Survives gateway restarts, plugin hot-reloads and `reconcile-platforms`: a self-healing wrapper on the stream consumer re-applies the patch on the first send after any adapter rebuild
- Writes a marker file with state and `pid=` so you can verify the patch was applied by the gateway process itself (not a stray CLI/cron process)

## How it works

Patches the live adapter's `TelegramAdapter` class via duck-typing across `sys.modules` (no upstream code edits): covers every class copy (real `plugins.*` package and namespaced `hermes_plugins.*`, deduped by identity) and installs a lazy backstop by wrapping `GatewayStreamConsumer._send_or_edit`. Boot-time retry works both through the event loop (`ctx.spawn_task`) and through a daemon thread when the loop is not running yet.

## Install

1. Copy this repo into the Hermes plugins directory, e.g. `/opt/data/plugins/telegram-sticky-ack/`
2. `hermes plugins enable telegram-sticky-ack` (or restart the gateway)
3. Verify: the plugin's log line appears and the marker file says `applied` with a matching `pid=`

Rollback: `hermes plugins disable telegram-sticky-ack`.

## Configuration

None required. Needs `platforms.telegram.extra.reactions = true` in config.yaml (stock Hermes setting).

## Version

v1.2.2 — see the detailed version history in the `__init__.py` docstring (boot-survival, reconcile-survival, retry-contract fixes).
