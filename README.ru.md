# Attention Coordinator

[![Hermes Agent](https://img.shields.io/badge/Hermes_Agent-plugin-6246EA)](https://hermes-agent.nousresearch.com/docs/) ![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB) ![Stage](https://img.shields.io/badge/stage-sandbox-orange) ![Default](https://img.shields.io/badge/default-HOLD-475569)

[English](README.md) · [Маршрутизация](NATIVE_RULES.md) · [Разработка](#разработка) · [План](PLAN.md)

**Плагин Hermes Agent**, который решает, когда стоит отвлечь владельца. Он анализирует уже собранные события, отсеивает шум и различает важную информацию, недостающий контекст и запрос разрешения. Изменения Hermes Core не нужны.

> [!IMPORTANT]
> Это версия для стенда. После установки не начинается сбор почты или сессий. Штатная Routine работает с **одним заранее выбранным запуском**, а не непрерывным потоком. Исполнитель умеет только создать тестовую заметку в SQLite. Используйте синтетические данные.

## Как работает

| Событие | Решение | Что происходит |
|---|---|---|
| Штатная проверка доступности | Молчание | Сообщения нет |
| Остановились сборки | Информация | Уведомление без ожидания ответа |
| «За какой месяц нужен отчёт?» | Уточнение | Ответ сохраняется как контекст, ничего не разрешает |
| «Создать заметку Release R7?» | Разрешение | Только точный ответ `APPROVE <digest>` на исходный запрос разрешает эту заметку |

Коллектор поддерживает Gmail и сессии Hermes. Перед анализом координатор сверяет JSON с записью запуска. План и результат доставки сохраняются в SQLite. При следующей проверке обработка продолжается без повторного сбора. Контрольные точки меняются после сверки результатов. При неопределённой отправке автоматический повтор блокируется. Гарантии однократной доставки нет.

## Установка

Нужны Python 3.11+ и актуальный Hermes с поддержкой плагинов, шаблонов автоматизаций и профильных Routines. Проверьте зависимости в [plugin.yaml](plugin.yaml) до их установки. Для нового профиля:

```bash
hermes profile create attention-coordinator --no-credentials --no-skills --no-alias
hermes -p attention-coordinator plugins install kas-cor/attention-coordinator/plugins/attention-coordinator --enable --yes-deps
hermes -p attention-coordinator ac-native setup
hermes -p attention-coordinator ac-native poll
hermes -p attention-coordinator cron list --all
```

Если отдельный профиль уже создан, пропустите первую команду. `--no-credentials` не копирует ключи, но общие авторизации Hermes могут оставаться доступными. Ожидаемый результат — `HOLD` и одна приостановленная Routine `attention-coordinator-hourly` в начале каждого часа, с локальной доставкой результата. Повторный `setup` сохраняет ID и настройки. Не создавайте второе задание из шаблона.

## Настройки

`setup` записывает настройки в `plugins.entries.attention-coordinator.settings.native` выбранного профиля.

| Ключ | Назначение |
|---|---|
| `profile`, `job_id` | Привязка к профилю и созданной Routine |
| `gate` | По умолчанию `hold`; `enabled` — отдельное решение для подготовленного стенда |
| `run_id` | Пустой до выбора конкретного собранного запуска |
| `telegram_owner` | Необязательный числовой ID личного чата владельца в виде строки |
| `mobile_push` | По умолчанию `false`. При включении коннектор получает полный текст, его могут показать сопряжённые устройства |

В `<profile-home>/attention-sandbox/` создаются `state.db` и `artifacts/`. База доставки и тестовые заметки появляются по мере необходимости отдельно от кода. Штатный маршрут не зависит от Unified Notify. Перед изменением настроек изучите [правила запуска](NATIVE_RULES.md). Ручной запуск, делегированный агент и постороннее задание не получают доступ к обработке.

[Telegram](TELEGRAM.md) поддерживает ответы, [Bot Chat](BOT_CHAT.md) — только информирование. Push не подтверждает действия. Если нет доверенного канала, вопрос не отправляется. После перезапуска незавершённые запросы могут потребовать ручной сверки.

## Обновление

```bash
hermes -p attention-coordinator plugins update attention-coordinator
hermes -p attention-coordinator ac-native poll
```

Источник — GitHub, а не симлинк на рабочий каталог. Перед обновлением изучите изменения. `setup` не перезаписывает текст существующей Routine. Если команда не найдена, проверьте профиль, зависимости и `hermes -p attention-coordinator plugins list`.

## Разработка

Устанавливайте **подкаталог плагина**, не корень с тестовыми примерами атак. После изменения `src/` или `plugin.yaml` на рабочей станции выполните `python scripts/package_plugin.py` и сохраните пакет вместе с исходниками. Флаг `--check` проверяет совпадение.

В изоляции выполните `python -m pytest -q tests/test_setup.py tests/test_native_runtime.py`. Для полного набора нужен `TEST_UNIFIED_NOTIFY_CLI` с путём к изолированной копии старого CLI. [Проверка SDK](integration/hermes_agent/native_smoke.py) использует реальный реестр Hermes и синтетические транспорт и контекст cron. [Ранний эксперимент с моделью](integration/hermes_agent/STAGE5.md) использовал другую очередь. Это не проверка реальной доставки. В [Issues](https://github.com/kas-cor/attention-coordinator/issues) не прикладывайте личные сообщения, ключи или базы.