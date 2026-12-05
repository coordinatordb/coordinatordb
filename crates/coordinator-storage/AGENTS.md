# coordinator-storage

## Граница

Crate задаёт нейтральный контракт между SQL-движком и табличными движками. Здесь находятся capabilities, scan/mutation types, `StorageEngine`, `StorageTable`, `StorageSession`, registry и maintenance. Конкретные MergeColumns и Memory импортируются сюда только как dev-зависимости при необходимости; production-зависимостей от них нет.

## Входные точки

- `src/engine.rs`: жизненный цикл `StorageEngine`, capabilities, validation и catalog hooks.
- `src/table.rs`: `StorageTable`, `ScanRequest`, курсоры, адреса строк и statement hooks.
- `src/session.rs`: открытые handles, snapshot pin, участники и finish/abort.
- `src/registry.rs`: регистрация и связывание engine/index kinds.
- `src/set.rs`, `ctx.rs`: представления хранения и контексты чтения/записи.
- `src/maintenance.rs`: контракт фоновых задач.

## Инварианты

- `StorageEngine` — разделяемый `Send + Sync` объект одного вида хранения. `StorageTable` — handle конкретной таблицы на одной SQL-сессии; процессное состояние живёт в `FileStore::caches`, а не дублируется в registry.
- Таблица адресуется каталожным UUID. Имя может измениться без смены хранения; процессный cache и файлы не должны зависеть от текущего имени.
- Чтение использует snapshot и остаётся действительным при последующих writes/drop. Все необходимые ресурсы удерживаются до снятия pin или завершения handle.
- `StorageSession::writable` открывает handle и добавляет участника один раз. Finish сначала вызывает `prepare_statement` всех участников, затем публикует их; abort вызывает `rolled_back` и не оставляет staged-состояние.
- `prepare_statement` не делает новую версию видимой. После durable commit point публикация в RAM не должна иметь обычного fallible шага; ошибки до него оставляют прежний snapshot действующим.
- `rolled_back` и `table_gone` не возвращают ошибку: очистка обязана завершиться либо оставить только то, что recovery удалит позже.
- `ScanRequest` содержит всю физическую работу, которую движок может выполнить безопасно: projection, key ranges, PREWHERE, indexes и probes. Отсечение может убрать только доказуемо неподходящие строки.
- `MaintenanceTask` является `Send`, владеет всем необходимым для `run`, не обращается к SQL-сессии, проверяет `Cancel` и удаляет неопубликованные результаты в `discard`.
- Изменение публичного storage trait синхронно проверяется во всех реализациях и тестовых engines. Capability объявляется только вместе с работающей реализацией.

## Маршрут изменения

Общую возможность сначала вырази в нейтральных типах, затем реализуй в подходящих движках и подключи planning/execution. Не добавляй в этот crate алгоритмы конкретного формата хранения. Изменение statement или snapshot contract обновляет `knowledge/CONTEXT.md`.
