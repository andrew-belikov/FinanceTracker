# Contributing

Краткие правила для изменений в `FinanceTracker`.

## Принципы
- Делайте атомарные PR: **1 PR = 1 цель**.
- Приоритет: корректность → простота → минимум изменений.
- Избегайте лишних абстракций и зависимостей.

## Правила для разработчиков и агентов

1. До изменений установите SHA, состояние рабочей копии и путь загруженного пакета. Не смешивайте проверки разных веток. Локальные настройки `AGENTS.md` и материалы аудитов остаются вне Git.
2. Укажите владельца финансового правила, валюту, единицы, локальную дату, момент оценки и потребителей. Для нового отчёта используйте общие функции `domain` и `database`. Отличия первой точки или периода фиксируйте в контракте. Отсутствие оценки нельзя считать нулём.
3. Для дефекта проверяйте пользовательский путь и контрольный случай. Добавьте повтор, коррекцию, пропуск и операцию на границе. Деньги сверяйте до копейки с независимым расчётом. Для процентов указывайте допуск и единицы. Проверьте, что нарушение условия ломает тест.
4. Для каждой фоновой отправки опишите ключ, момент фиксации данных, обязательные части, смену владельца аренды, частичный повтор и неопределённый ответ. При неизвестном результате передачи автоматический повтор может создать дубликат.
5. Для временного адаптера назовите потребителей и условие удаления. До удаления проверьте динамические экспорты, точки входа, сценарии оператора и тесты. Новые потребители фасадов запрещены проверкой границ. Переносите подмены в тестах к владельцу функции.
6. Перед тестовой очисткой PostgreSQL проверьте реальное имя и локальный адрес одноразовой базы. Проверка восстановления должна доказать сохранность источника. Меняйте контракт, manifest, примеры и проверки вместе со схемой или смыслом показателя.
7. Полный CI обязателен перед разрешённой публикацией. Отдельно запустите PostgreSQL 16 и контейнерную проверку из `.github/workflows/ci.yml`. Вторая включает настоящий PDF, успешное восстановление, повреждение архива и отмену. В интеграционной серии проверяются конкурентные операции, обновление со старыми данными и план запроса. Для пропуска укажите причину, ответственного и проверку взамен.
8. Не публикуйте коммит без поручения на конкретную ветку или ревизию. При изменении поведения обновите документацию и `CHANGELOG.md`, при изменении процесса обновите этот файл.

## Локальная проверка
Из корня проекта:

```bash
python3 -m compileall src
python3 -m coverage run -m unittest discover -s tests -p 'test_*.py'
python3 -m coverage report
python3 -m ruff check src tests --select E9,F
python3 -m bandit -r src -ll -q
python3 -m mypy
python3 scripts/check_module_size.py
export APP_ENV_FILE=.env.example
docker compose --env-file "$APP_ENV_FILE" config --quiet
python3 scripts/verify_compose_env.py
python3 scripts/scan_secrets.py --history
```

GitHub Actions workflow `CI` дублирует базовую проверку на `push` и `pull_request`:
- создаёт временный `.env` из `.env.example`, проверяет его путь, владельца и права;
- устанавливает только hash-locked зависимости из `requirements/*.txt`;
- выполняет `compileall`, Ruff-проверку `E9,F`, Bandit-проверку medium-and-higher,
  строгую mypy-проверку публичных модулей config/domain/retry-policy,
  guardrail размера крупных multi-purpose modules,
  полный `unittest` suite и coverage gate production-пакета `financetracker`
  (минимум 64%);
- запускает workflow/dependency/Compose/smoke contract checks и secret scan;
- передаёт `APP_ENV_FILE` каждому вызову Compose через явный `--env-file`;
- проверяет подстановку обязательных `POSTGRES_*` на синтетическом env-файле без
  публикации значений или развёрнутого Compose-конфига.

Отдельные CI jobs также выполняют PostgreSQL 16 integration-путь (чистая
миграция, повторный запуск и `migrate --check`) и собирают все first-party
образы. Compose smoke запускает изолированные `db`/`migrate` через
`compose.ci.yml`; production external volume и сети при этом не используются.
В этом же стеке `tests/check_restore_drill.sh` проверяет успешное восстановление,
отказ на повреждённой копии, штатную отмену и удаление временных ресурсов.

Изолированный стек после проверки восстановления выполняет `bash tests/check_provider.sh`. Проверка создаёт тестовую роль и синтетические записи, останавливает только тестовый контейнер поставщика. [Инструкция для поставщика](docs/contracts/provider.md) описывает включение в Deploy и автоматический откат.

Workflow `Deploy FinanceTracker` запускается только после успешного `CI` для
`push` в `main`. Он берёт `head_sha` завершившегося CI, создаёт одноразовый чистый
detached checkout этого SHA, проверяет точный `HEAD` и пустой `git status` до
build. Ручной и независимый от CI deploy отключён.

Образы получают tag `git-<полный SHA>`. Перед запуском deploy фиксирует их Docker
image IDs, передаёт Compose именно эти неизменяемые IDs и после `up` сверяет с
ними поле `.Image` каждого контейнера, включая одноразовую миграцию. Image IDs
вместе с CI run ID и source SHA сохраняются в summary deploy-run. На homeserver
workflow берёт из операторской копии только защищённый `.env` и сохраняет
работающий контейнер PostgreSQL.
Секретный `.env` остаётся в каноническом серверном каталоге и передаётся Compose
через `APP_ENV_FILE` и явный `--env-file`. Он исключён из Docker build context
allowlist-правил `.dockerignore` и не выводится в логи.

Для штатной выкладки нужна внешняя закрытая сеть `vpngateway_financetracker`.
Compose передаёт переменные по списку для каждой роли. Добавляя параметр,
обновите `compose.yml` и проверку в `scripts/verify_compose_env.py`.
В CI используется собственная изолированная сеть. Инструкция по возврату
бота на предыдущий SOCKS есть в [руководстве](docs/RUNBOOK.md).

Deploy запускает одноразовый сервис `migrate`, ждёт healthcheck сервисов и
отдельно проверяет, что pending-миграций нет. Если включён `OLLAMA_ENABLED`,
оператор передаёт также `-f compose.ollama.yml`; базовый stack не требует
внешней Ollama-сети. Уже применённые файлы миграций не редактируйте:
создавайте новый датированный forward-файл.

Checksum миграции считается по точным байтам файла. Четыре ранние миграции,
которые production ledger зарегистрировал с CRLF, закреплены в `.gitattributes`;
не нормализуйте их окончания строк. Контракт
`tests.test_migration_byte_identity` проверяет checkout policy и SHA-256 этих
уже применённых файлов.

Healthcheck `tracker` становится успешным только после начальной инициализации БД,
снимка и синхронизации операций. Healthcheck `bot` требует успешный startup smoke
и живой процесс polling. Оба сервиса поддерживают атомарный приватный ready-state,
привязанный к PID и времени старта процесса; просроченный или чужой state считается
невалидным.

## Обновление Python-зависимостей

Прямые зависимости задаются в `requirements/*.in`, а устанавливаемыми файлами
являются сгенерированные `requirements/*.txt` с exact versions и PyPI hashes.
Для обновления используйте Python 3.12 resolver и проверяйте diff lock-файлов:

```bash
uv pip compile requirements/bot.in --generate-hashes --python-version 3.12 -o requirements/bot.txt
uv pip compile requirements/dev.in --generate-hashes --python-version 3.12 -o requirements/dev.txt
uv pip compile requirements/reporter.in --generate-hashes --python-version 3.12 -o requirements/reporter.txt
uv pip compile requirements/tracker.in --generate-hashes --python-version 3.12 -o requirements/tracker.txt
```

## Версии и релизы

Текущая официальная версия — `1.0.0`. Используйте SemVer в формате
`MAJOR.MINOR.PATCH`: `PATCH` — исправление без изменения контракта, `MINOR` —
обратно-совместимая возможность, `MAJOR` — несовместимое изменение. Перед релизом обновите `CHANGELOG.md`, пройдите CI и
создайте annotated tag `vMAJOR.MINOR.PATCH` для проверенного commit SHA. Не
создавайте тег или GitHub Release для непроверенного commit.

## Что обязательно в PR-описании
Используйте структуру:

### What changed
- Краткий список изменений по пунктам.

### How to verify
- Точные команды, которые запускались для проверки.

### Risks/Open questions
- Ограничения, компромиссы, неочевидные риски.

### How to apply
- Команды для обновления/запуска/логов (Docker):

```bash
export APP_ENV_FILE=.env
docker compose --env-file "$APP_ENV_FILE" up -d --build --force-recreate --wait
docker compose --env-file "$APP_ENV_FILE" run --rm migrate --check
docker compose --env-file "$APP_ENV_FILE" ps
docker compose --env-file "$APP_ENV_FILE" logs --tail=200 bot
docker compose --env-file "$APP_ENV_FILE" logs --tail=200 tracker
```
