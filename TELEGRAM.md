# TelegramChannel: интеграция с Hermes Gateway

`src/native_telegram.py` — канал `telegram` для `src/native`. Это не самостоятельный Telegram-клиент: токен не загружается, polling не запускается. Проверены исходники stock Hermes и локальная цепочка с синтетическими событиями; реальной отправки и проверки live-профиля не было.

## Подключение

```python
from src.native import build_adapter, make_factory, register
from src.native_telegram import TelegramChannel

telegram = TelegramChannel(profile=profile, owner_user_id=owner_id, chat_id=chat_id)
factory = make_factory(telegram=telegram, bot_chat=bot_chat, use_telegram=True)
adapter, verifier = build_adapter(factory, db_path, profile=profile)  # новая БД: HOLD
register(ctx, factory=factory, adapter=adapter)
```

- Профиль, положительный числовой ID личного аккаунта и числовой ID чата (строки) задаёт доверенная конфигурация, не модель. `trusted_actor()` возвращает ID владельца. Нужен тот же экземпляр канала для отправки и обоих хуков. Сам по себе импорт или вызов `native.register(ctx)` без фабрики и адаптера канал не создаёт.
- Создавайте маршрут после подключения транспорта: если фабрика фиксирует выбор при первой проверке, ранний `is_connected() == False` оставит Bot Chat основным. Отдельный процесс CLI/cron без runner не получает Telegram-транспорт. Аргумент `adapter=` предназначен для изолированной подстановки, не для обхода маршрутизации в Gateway.
- Синхронный `adapter.enqueue` вызывайте из рабочего потока (`await asyncio.to_thread(adapter.enqueue, payload)` в async-коде), не блокируя gateway loop. Сам `channel.send` можно `await` на loop Gateway; из другого loop отправка передаётся через `run_coroutine_threadsafe` с ожиданием до 60 с. После начала попытки ошибка, таймаут, частичная доставка или отсутствие подтверждённого положительного ID означают `unknown`, не основание для fallback. До попытки отсутствие транспорта даёт `unavailable`.

## Сверка с исходниками Hermes

- `gateway/run.py`, `gateway/authz_mixin.py`, `gateway/outbound/senders.py`: `_gateway_runner_ref()` → `_authorization_adapter(Platform.TELEGRAM, profile)` и `_shared_bot_target_allowed(Platform.TELEGRAM, profile, chat_id, None)`. Подстановки из `runner.adapters` нет. `gateway/run_startup.py` устанавливает `runner._gateway_loop`. `gateway/platforms/base.py` определяет `is_connected` как **свойство**, а `build_source` сохраняет слабую ссылку на принимающий адаптер. Это внутренние интерфейсы конкретной версии, не стабильный публичный SDK.
- `plugins/platforms/telegram/adapter.py`: `await adapter.send(chat_id=..., content=...)` возвращает `SendResult`. Нужны `success is True` и `message_id`; для разбитой отправки коррелируется только первый ID. `_build_message_event` передаёт PTB `Message` в `raw_message`, но не устанавливает `reply_to_is_own_message`. Один такой флаг не доказывает авторство.
- `gateway/run_inbound_hooks.py`: `pre_gateway_dispatch(event, gateway, session_store, ...)` вызывается **до** авторизации. Никаких решений здесь нет. Сверяются принимающий адаптер, профиль (при отсутствии — только подтверждённый `_primary_profile_name`), чат, личный `from_user`, исходный текст, ID сообщения и прямой ответ на отправленное сообщение того же `_bot.id`. Боты, `sender_chat`, пересылки, правки, подмена текста и отсутствие исходного PTB-сообщения не допускаются. Отправки отслеживаются в памяти процесса; после перезапуска восстановление из SQLite не реализовано.
- `gateway/run_inbound_consumer.py` и `gateway/session.py`: `post_gateway_admission(session_key, platform, source, message_id, text, ...)` получает `source.to_dict()` **без** `is_bot` и ссылки на адаптер. Нужна одноразовая запись pre-хука (до 60 с, максимум 256 записей) с неизменными профилем, чатом, пользователем, темой, ID и текстом. Если Gateway перехватил сообщение раньше или хуки исполняются на разных экземплярах, ответ не принимается.
- После проверки синхронный `adapter.on_reply(request_id=..., actor_id=..., chat_id=..., parent_id=..., message_id=..., text=...)` сохраняет ответ. Только `True` даёт `{'action': 'handled'}`. Иначе Gateway может продолжить обычную обработку; отказ канала не блокирует агентский ход. Ответ — данные, а не разрешение: срок и одноразовость проверяет маршрутизатор, точный `APPROVE <digest>` — координатор. Не экспортировать `on_reply` как пользовательскую команду или инструмент.

## Офлайн-проверка

`tests/test_native_telegram.py` использует синтетические runner, транспорт и PTB-подобные объекты, реальные `ChannelFactory`, `NativeNotifyAdapter`, временную SQLite и `NativeReplyVerifier`. Тесты проверяют выбор профиля, loop отправки, подтверждение доставки, пару хуков, подмены и повтор ответа. Они не запускают настоящий Gateway, не проверяют настройки доступа Telegram и не активируют плагин.
