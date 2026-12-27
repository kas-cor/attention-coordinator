# Bot Chat и дополнительный Mobile Push

```python
from src.native_bot_chat import BotChatChannel

channel = BotChatChannel(profile="pet-projects")  # mobile_push=False
result = await channel.send("Отчёт готов", request_id="report-42")
```

`BotChatChannel(profile=..., mobile_push=True)` дополнительно запрашивает push.
Канал не принимает ключи, токены или идентификатор доверенного лица.

**Только уведомления.** Ни ответ агента в `reply`, ни завершение prompt,
ни произвольный текст не подтверждают личность человека и связь с запросом.
`register(ctx, on_reply=...)` не ставит обработчиков и не вызывает callback;
`trusted_actor()` возвращает `None`, `is_authorized()` — `False`.
Для принятия решения нужен другой канал с проверкой отправителя.
Не передавайте события Bot Chat напрямую в `NativeNotifyAdapter.on_reply`.

## Доставка

Путь профиля задаёт `hermes_cli.profiles.get_profile_dir`. При ошибке нет
подмены текущим профилем. Канал сначала проверяет `read_delivery_result`,
затем при отсутствии квитанции вызывает `find_canonical_live_owner` и
`deliver_to_live_owner(..., delivery_id=..., presentation="notice")` из
`bots.live_delivery`. Это вход в автоматический ход Bot Chat, не пассивная
запись в историю. Если чата ещё нет, его создаёт gateway.

- `unavailable`: не было отправки (включая `PreDialError`); возможен fallback.
- `queued`: `queued`, `claimed` или переходный `canonical` с admission ID.
  Синхронный `channel.status(request_id)` перечитывает квитанцию без отправки.
- `delivered`: подтверждён `settled`, а не прочтение человеком.
- `unknown`: неоднозначный результат, ошибка после начала RPC, несовпадение
  квитанции или неподтверждённое завершение. Не повторять и не менять канал.

`chat_id` — `session_id` из квитанции, `message_id` — `bot:<delivery_id>`
(идентификатор запроса gateway, не Telegram ID). Адаптер, ожидающий только
целочисленный Telegram ID, не сможет представить этот статус как Telegram-доставку.
Ключ — SHA-256 от `profile|request_id`. Для нового уведомления нужен новый ID.
`status` знает только запросы этого экземпляра; для остальных возвращает `None`.

## Mobile Push

При явном включении и новой квитанции `queued` или `delivered` канал вызывает
`standalone_sender_fn` зарегистрированной и включённой платформы `push` только
для текущего профиля (`profile_matches_home`). Коннектор получает весь текст;
`session_id` группирует уведомления, не ограничивая круг сопряжённых устройств.
Настройки и секреты остаются у Hermes и коннектора. Если платформы нет или
push не подтверждён, статус Bot Chat не меняется. Чтение квитанции не шлёт push.
Независимые уведомления самого коннектора о завершении хода этот флаг не отключает.

Офлайн-тесты используют подмены модулей по контрактам `gateway/session_bot.py`,
`bots/live_delivery.py` и `hermes-mobile-app-connector/push/adapter.py`.
Они не проверяют живую доставку и не требуют подключённого телефона.
