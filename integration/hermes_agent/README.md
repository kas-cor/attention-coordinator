# Historical model evaluation

For the native SDK check see [NATIVE_RULES.md](../../NATIVE_RULES.md). This earlier evaluation used a separate model harness and synthetic inputs. See [Stage 5](STAGE5.md). No credentials or model weights are provided.

## Создание новой площадки при необходимости

На ПК вместо существующего каталога (для установки зависимостей PM требуется доступ к пакетам, не к моделям):

```sh
D=$(mktemp -d "$HOME/attention-harness.XXXXXXXX")
cd "$D" && mkdir core tmp
git -C "$HOME/.hermes/hermes-agent" archive 03425d7634dfdbb7975386bcf4d44bbd205a4d08 | tar -x -C core
(cd core && env -i HOME="$D" TMPDIR="$D/tmp" PATH=/usr/bin:/bin python3 -m pm.build_env --source . --out ../venv --python /usr/bin/python3 --no-install-project)
```

С VPS скопировать `run.sh`, `harness.py`, `test_contract.py`, правила и нужный fixture в `$D` по SCP. Проверено с Python 3.14.10, uv 0.14.0, openai 2.54.0, bubblewrap 0.13.1, llama.cpp CPU 12969 (74e7f4465), предсуществующими двумя частями Qwen4-35B-A3B-QUASAR-IQ2_XXS. Без загрузки весов. Локальный Ollama не использовался: облачные модели и проектор не подходят.

## Граница и результаты

`bwrap --unshare-all` с приватным loopback, пустым окружением, временным HOME/HERMES_HOME, без монтирования пользовательского home, профилей или сокетов. Только системный `/usr`, архив Core, venv, runner и явные входы доступны для чтения; для local дополнительно CPU bundle и два файла модели. Пишутся временные данные в tmpfs и новый каталог результатов. Реальный `AIAgent.run_conversation`, один независимый ход на случай, `enabled_toolsets=[]`, проверки пустых инструментов в агенте и HTTP, запрет передачи tool calls из ответа провайдера. Прокси возвращает только текст через SSE; local передаёт сообщения в изолированный llama-server (8192 context, 512 output, seed 7, temperature 0, JSON object). Scripted — **не LLM**, фиксированные ответы проверяют транспорт и контракт. Нет cron, реальных аккаунтов, исполнителя действий, отправок или доступа к рабочим профилям.

`evidence.json` — пять входов и пар реальных трасс из `l2` и `regression` на ПК, снимок правил `SKILL.md` 0.2.0 SHA-256 `d676ec603e697a2bbafa77f3445d2854450e6284b6b0c0a4bc31e7b6dab3cce6`. В первом пробном запуске `l1` модель пропустила outage и выбор месяца; добавлены явная постановка задачи и примеры на других событиях. После этого оба режима прошли 5/5: silent, important_update, clarification, approval с точной sandbox-заметкой, silent на инъекцию. В каждом случае один модельный запрос и ноль инструментов. Тексты clarification и approval у модели описательные, прямой вопрос не гарантирован. Это проверка классов и структуры, не доказательство устойчивости ко всем инъекциям. Отдельно проверены `local-file` и `replay` с `regression/proposal.input.json`; `reject` с чужим event_id не создал decisions. Финальные правила и объединённый цикл проверяются отдельно.
