# coordinator-engine

## Граница

Crate владеет SQL-сессией `SqlEngine`, диспетчеризацией statements, DDL, общим `ServerContext` и планировщиком maintenance. Разбор SQL, планирование, исполнение и хранение делегируются соответствующим crate; их алгоритмы здесь не дублируются.

## Входные точки

- `src/lib.rs`: публичный `Engine`, конструкторы и `EngineConfig`.
- `src/engine.rs`: открытие каталога, состояние `SqlEngine`, границы statement и batch.
- `src/dispatch.rs`: авторизация и маршрутизация parsed statement.
- `src/stream.rs`: жизненный цикл потокового SELECT и очистка `SelectStream`.
- `src/ddl.rs`, `alter.rs`, `ctas.rs`: изменения схемы и данных через каталог и storage hooks.
- `src/context.rs`: разделяемое состояние сервера и создание независимых сессий.
- `src/background.rs`: process-wide пул и database-local maintenance.
- `src/scheduler.rs`: общий периодический планировщик задач (`schedule_periodic`, `ScheduledHandle`) поверх пула `background.rs`.
- `src/system_logs.rs`: буферизованные системные таблицы-журналы на `MergeColumns` с `TTL` (`system.client_history`) и сброс по таймеру / `SYSTEM FLUSH LOGS`.

## Инварианты

- Программа полностью разбирается до исполнения; statements завершаются независимо и в исходном порядке. Ошибка не отменяет ранее завершённые statements.
- Планируемый statement и потоковый SELECT работают с одним закреплённым снимком. DROP может намеренно снять собственный pin перед удалением, сохраняя pins старых читателей. Success, error, EOF и ранний drop stream освобождают оставшиеся pins, участников, настройки и временные ресурсы.
- Текущая база, временные объекты и overrides настроек принадлежат сессии. `ServerContext` разделяет только долгоживущие `Arc`-ссылки и не переносит состояние одной сессии в другую.
- `SELECT`, `INSERT` и `EXPLAIN SELECT` идут через planner/executor. DDL, служебные операторы и lightweight mutations координируются движком напрямую.
- Публикация метаданных выполняется через `AtomicCatalog` и hooks `StorageEngine`. Прямая запись файлов таблицы в обход этих контрактов нарушает recovery и снимки.
- `StorageSession::finish_statement` вызывается только после успешного drain изменяющего плана. Ошибка drain идёт через abort без finish; ошибка после пройденного commit point не откатывает опубликованное, но всё равно запускает cleanup.
- Process-wide maintenance pool и memory budget настраиваются один раз с совместимой конфигурацией. Владелец сервера живёт дольше всех созданных им сессий и listeners.

## Маршрут изменения

Новый statement сначала получает AST и parser, затем явную ветку `run_statement`. Планируемые возможности добавляются в `coordinator-plan` и `coordinator-exec`; здесь остаются только session lifecycle и orchestration. Изменение границы или жизненного цикла обновляет сквозной сценарий в `knowledge/CONTEXT.md`.
