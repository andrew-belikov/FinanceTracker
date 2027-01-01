# Changelog

## Не выпущено

- Добавлен [разовый экспорт ИИС для FamilyLauncher](docs/contracts/launcher-iis.md).
  Собственные взносы и выводы исключены из доходности. Экспорт запускается
  системным Python 3.12 без дополнительных пакетов и контейнеров.

- Telegram-бот использует общий VPNGateway. До выкладки нужна закрытая сеть
  `vpngateway_financetracker`. Выпуск и возврат образов больше не собирают
  локальный Xray. Приложения получают только объявленные переменные.
  При перезапуске тестовая рассылка отключена, плановые уведомления сохранены.

- Добавлен [поставщик для PersonalGateway](docs/contracts/provider.md) с отдельной ролью чтения. Доступны состав, история, операции, доходность и календарь.

- Сохранена последняя корректная оценка при неполном ответе брокера. Сводка за день дожидается загрузки операций до момента оценки.
- Исправлены перенос и отмена выплат, отдельный учёт удержаний и возвратов, прогноз купона после выплаты. Раз в сутки сверяются операции за последние 30 дней.
- Согласованы даты годовых графиков, денежные потоки между оценками, TWR, XIRR и месячный отчёт. В PDF используются единый снимок БД и общие правила выбора лучшего и худшего дня.
- При повторной отправке вечерней сводки используются сохранённые текст и график. Бот учитывает первый взнос на пустом счёте и повторяет незавершённые задания в пределах дня.
- Для обновления нужна [миграция схемы v4](docs/contracts/database-schema.md). Сохраняйте том виджета отдельно от архива PostgreSQL.

- Проверка восстановления перед выкладкой использует отдельный временный экземпляр PostgreSQL. Рабочая база служит источником резервной копии.

- Трекер перепроверяет пустой ответ с нулевой оценкой перед записью, чтобы разовый сбой брокерского API не искажал внутридневной минимум.

- Восстановлена автоматическая выкладка на homeserver. Обновления TLS, зависимостей, PostgreSQL и Xray включены в проверяемую конфигурацию. Сохранены состояние виджета и действующий контейнер БД.

- В логах маскируются Telegram-токены без префикса bot, значения password и token в тексте и идентификаторы доступа из VLESS-ссылок.

- Добавлена команда `/today_widget`. Отправляет в личный чат новый HTML-виджет со стоимостью портфеля, расшифровкой изменения и выбором точек внутридневного графика. Бот обновляет последний отправленный виджет и удаляет предыдущий при замене, если Telegram разрешает удаление.

- Исправлена переоценка бумаг с покупками и продажами: подтверждённый результат включается в цены бумаг, а НКД сделок и комиссии учитываются отдельно. Поле дневного изменения сокращено до «Изменение:».

- Исправлено расхождение `/today` и будничного итога: общий расчёт изменения, точные границы периода, отдельные вклады цен и НКД, выплаты до налога и расходы без повторного учёта. Снижение НКД сопровождается сверкой с календарём купонов; ожидаемые выплаты не прибавляются к балансу. Диаграмма дополнена полной расшифровкой изменения.

- Минутные данные доставленного внутридневного итога сохраняются до первого успешного сбора нового дня. Добавлена отдельная команда проверки и повторной отправки без сброса состояния плановой рассылки; недоставленные дни сохраняются для повторных попыток.
- В будничном внутридневном итоге добавлены названия бумаг в формате `Название (Тикер)` на диаграмме и в сообщении; каждый вклад в рост или снижение выводится отдельной строкой.
- На внутридневном графике убрана длительная ночная пауза, в том числе после изменения около полуночи; исправлена шкала времени на таймзону бота и добавлена слабая отметка начала основных торгов в 10:00 по Москве. Минимум, максимум и последнее значение подписаны суммами в тысячах рублей с одним знаком после запятой. Дневные расчёты используют все наблюдения.

## [1.0.0] - 2026-09-15

- Первый стабильный релиз FinanceTracker: модульная архитектура, формализованные API и конфигурационные контракты, PostgreSQL migrations и production-ready Docker deploy.
- Добавлены CI gates, restore drill перед deploy, health checks, структурированное безопасное логирование и regression-проверки расчётов.
- Проверены production-derived данные, API reporter и финансовые вычисления перед выпуском.

## [0.1.2] - 2026-03-24

- Reworked `/dataset` to use a period-first contract: removed misleading lifetime-style `total_return_*` fields and added `period_start_value`, `period_end_value`, `period_net_cashflow`, `period_pnl_abs`, `period_twr_pct`, `has_full_history_from_zero`, `positions_value_sum`, `reconciliation_gap_abs`, and `reconciliation_by_asset_type`.
- Added `logical_asset_id` and source-aware identity fields to dataset exports (`asset_uid`, `instrument_uid`, `position_uid`) to make downstream analytics resilient to FIGI changes such as the LQDT migration case.
- Normalized dividend/coupon tax operations into `income_tax` in dataset exports and fixed double counting: taxes already represented in `income_events` are no longer subtracted a second time from `operations`.
- Added source-model support for richer dataset exports: new migration `migrations/20260324_dataset_source_fields.sql`, extended `portfolio_positions` fields, and new `asset_aliases` table for logical asset mapping.
- Added `src/tracker/repair_operations_description_encoding.py` for one-off repair of mojibake in `operations.description` after Windows backup migrations, plus shared text helpers and tests.
- Updated README deployment and verification instructions for the new dataset migration, repair step, and `/dataset` contract.

## [0.1.1] - 2026-01-15

- Added unified structured JSON logging via `src/common/logging_setup.py`. All logs now emit JSON Lines to stdout/stderr to meet new logging requirements.
- Replaced all `print` statements in `src/tracker/app.py` with structured logging calls using the new logger. Errors are logged with `logger.exception` including stack traces.
- Updated `src/bot/bot.py` to use the unified logging module instead of `logging.basicConfig`.
- No functional changes to existing features or build process; the project continues to build and run as before.

## [0.1.0] - 2026-01-16

- Initial public version.
- Docker-based deployment (Postgres + tracker + Telegram bot).
- Config via .env.
