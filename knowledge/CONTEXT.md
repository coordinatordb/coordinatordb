# Контекст CoordinatorDB

CoordinatorDB — реляционная база данных, реализованная на Rust. Она предоставляет
встраиваемую библиотеку SQL-соединений, собственный TCP-сервер и интерактивный клиент,
а также отключаемый HTTP-интерфейс. HTTP включён по умолчанию только на loopback-адресе;
при наличии `users.xml` все его маршруты, кроме `/ping` и CORS-preflight `OPTIONS /`,
требуют Basic-аутентификации, включая встроенный Playground. Native HELLO версии 12
передаёт credentials того же пользователя; при включённом `<tls>` native TCP выполняет
TLS-handshake до HELLO, а клиент проверяет сертификат через WebPKI или `tls_ca`.
Приоритеты проекта — скорость запросов и низкое потребление памяти.

## Карта архитектуры

Основной маршрут SELECT: `Connection` или сетевой транспорт → `SqlEngine` → SQL AST → `Plan` → `BlockCursor` → `StorageTable` → `FileStore`. В обратную сторону запрос возвращает типизированные блоки через `QueryStream`; `RowCursor` остаётся для явно поддерживаемых fallback и построчных внешних границ.

### Назначение crate

| Crate | Ответственность и первый файл для чтения |
|---|---|
| `coordinator` | Стабильная встраиваемая `Connection`-обёртка; `src/lib.rs`. Не переносить сюда реализацию компонентов. |
| `coordinator-cli` | Бинарник `coordinator-db`: CLI, native TCP, HTTP, Playground, backup/restore; `src/main.rs`, затем `src/server.rs` или `src/client.rs`. |
| `coordinator-engine` | SQL-сессия, диспетчеризация операторов, DDL, общий `ServerContext` и фоновое обслуживание; `src/lib.rs`, `src/engine.rs`, `src/dispatch.rs`. |
| `coordinator-sql` | Токены, AST, recursive-descent/Pratt parser и каноническое форматирование SQL; `src/lib.rs`. |
| `coordinator-catalog` | Определения объектов, UUID-идентичность, атомарные метаданные и снимки каталога; `src/def.rs`, `src/atomic.rs`. |
| `coordinator-plan` | Связывание имён и типов, выбор путей доступа, компиляция AST в `Plan`; `src/query_planner.rs`, `src/plan.rs`. |
| `coordinator-expr` | `EvalExpr`, построчное и блочное вычисление выражений; `src/ir.rs`, `src/block_eval.rs`. |
| `coordinator-functions` | Реестр и реализации скалярных, агрегатных и табличных функций; `src/registry.rs`, `src/lib.rs`. |
| `coordinator-exec` | Исполнение `PlanNode`, блочные и строковые курсоры, параллелизм, spill и состояние запроса; `src/runner.rs`, `src/executor.rs`, `src/runtime.rs`. |
| `coordinator-storage` | Нейтральные контракты `StorageEngine` и `StorageTable`, реестр движков, участники statement и maintenance; `src/engine.rs`, `src/table.rs`, `src/session.rs`. |
| `coordinator-storage-mergecolumns` | Дисковые неизменяемые части, гранулы, индексы, слияния, мутации и TTL; `src/lib.rs`, `src/table.rs`, `src/part/`. |
| `coordinator-storage-memory` | RAM-версии таблиц, durable snapshot/journal и связанные ограничения; `src/lib.rs`, `src/store.rs`, `src/table.rs`. |
| `coordinator-files` | `FileStore`, сегментированный контейнер `ContainerStore` (`data-1.cdb`, `data-2.cdb`, …), диски и политики, общие кеши, блокировка `data-1.cdb` и опциональный физический PITR-журнал; `src/store.rs`, `src/container/mod.rs`, `src/database.rs`, `src/recovery.rs`. |
| `coordinator-snapshot` | Удержание снимков и отложенное удаление ресурсов, нужных старым читателям; `src/lib.rs`. |
| `coordinator-columns` | `ColumnBuffer`, `Block`, `RowSelection` и колоночные кодеки; `src/block.rs`, `src/buffer.rs`, `src/lib.rs`. |
| `coordinator-blocks` | Чек-суммированные сжатые дисковые блоки и числовые потоки; `src/lib.rs`. |
| `coordinator-memory` | Общий учёт памяти и RAII-резервации; `src/lib.rs`. |
| `coordinator-types` | `DataType`, `Value`, `Error`, `ErrorCode`, идентификаторы и примитивы, разделяемые всеми слоями; `src/lib.rs`. |
| `coordinator-system` | Схемы и строки системной базы, процессы и реестр системных таблиц; `src/lib.rs`, `src/registry.rs`. |
| `coordinator-fileformat` | Реестр и кодеки входных/выходных форматов, включая потоковый INSERT; `src/format.rs`, `src/input.rs`, `src/output.rs`. |
| `coordinator-output` | Рендеринг результатов CLI и HTTP; `src/lib.rs`. |
| `coordinator-arrow` | Arrow IPC и Parquet, преобразование схем и блоков; `src/lib.rs`. |
| `coordinator-collation` | Имена, сравнение и ключи Unicode collation; `src/lib.rs`. |
| `coordinator-collation-gen` | Генератор данных collation; `src/main.rs`. |
| `coordinator-playground` | Встраиваемые production-assets Playground; исходники в `web/`, Rust-интерфейс в `src/lib.rs`. |

Зависимость должна идти от верхнего слоя к контрактам нижнего слоя. Конкретные табличные движки регистрирует `coordinator-engine/src/registry.rs`; `coordinator-storage` их не импортирует. Правила центральных crate и их инварианты находятся в ближайших `AGENTS.md`.

### Сквозные сценарии

**1. Запуск и восстановление каталога**

1. `coordinator-cli/src/main.rs::main` выбирает команду; `server.rs::serve` и `listen` загружают конфигурацию, пользователей и listeners.
2. `coordinator/src/lib.rs::Connection::open_with_config_and_connections` делегирует открытие `coordinator-engine`.
3. `coordinator-engine/src/engine.rs::SqlEngine::open_directory` открывает `DatabaseDir` (поверх `ContainerStore` в `data-1.cdb`, `data-2.cdb`, …), настраивает `DiskRegistry`, при включённом `recovery_journal` оборачивает файлы в `RecoveryFiles` и создаёт `AtomicCatalog`. Временные spill-файлы и рабочие каталоги Playground размещаются в системной временной папке ОС.
4. `DatabaseDir::recover_once` вызывает `coordinator-engine/src/database.rs::recover`; каждый зарегистрированный `StorageEngine::recover` восстанавливает собственные таблицы.
5. Сервер один раз сохраняет владельца каталога и раздаёт сессии через `ServerContext::connect`; HTTP использует `http.rs::run_worker`, native TCP — `server.rs::session`.

**2. Потоковый SELECT**

1. Транспорт вызывает `Connection::query_stream_*`; `coordinator-engine/src/stream.rs` проверяет одно выражение, режим read-only и границы `FORMAT`.
2. Начало statement закрепляет snapshot, обновляет `CatalogSnapshot`, применяет request/session settings и регистрирует процесс запроса.
3. `QueryPlanner::plan_for_snapshot` в `coordinator-plan/src/query_planner.rs` вызывает `compile_select`, связывает имена и выражения, выбирает access path и отмечает независимые параллельные части.
4. `StreamingExecutor::execute_blocks` в `coordinator-exec/src/runner.rs` строит дерево `BlockCursor`. Листы scan формируют `ScanRequest` и открывают `StorageTable` через `StorageSession`.
5. `QueryStream::next_block_batch` возвращает `StreamBlock`. Native TCP кодирует протокол через `coordinator-cli/src/protocol.rs`; HTTP и CLI используют `coordinator-output` либо прямой блочный writer.
6. EOF, ошибка и раннее закрытие `SelectStream` освобождают cursor, snapshot pin, настройки и ресурсы statement.

**3. INSERT и публикация statement**

1. Parser отделяет prefix `INSERT` от форматированного тела. Транспорт передаёт порции через `Connection::query_batch_*`; обычный SQL использует общий `plan_and_collect`.
2. `compile_insert` создаёт `PlanNode::Insert` с отображением колонок, defaults/generated fills и проверками.
3. `coordinator-exec/src/ops/insert.rs::InsertCursor` читает источник на старом snapshot, формирует полные логические строки, проверяет ограничения и вызывает `StorageTable::append`.
4. `StorageSession::writable` добавляет таблицу в участники statement. После успешного drain движок вызывает `StorageSession::finish_statement`: сначала `prepare_statement` всех участников, затем `finish_statement`; ошибка вызывает `abort_statement`.
5. MergeColumns записывает временные части: одна часть публикуется атомарным rename, а группа частей использует durable pending/committed intent из `insert_intent.rs`. Persistent Memory сначала делает durable journal/group commit и только затем переключает `Arc<Version>`.
6. `finish_batch` завершает потоковую вставку, `abort_batch` удаляет неопубликованное состояние. После записи движок планирует maintenance.

**4. CREATE, CHANGE и DROP**

1. `coordinator-engine/src/dispatch.rs::SqlEngine::run_statement` авторизует DDL и направляет его напрямую в движок, минуя query planner.
2. `ddl.rs`, `alter.rs` и `ctas.rs` проверяют определение через каталог, planner и зарегистрированный `StorageEngine`.
3. `coordinator-catalog/src/builder.rs` создаёт типизированный `TableDef`; `atomic.rs` атомарно записывает канонический SQL и публикует новый снимок каталога.
4. Хуки `StorageEngine::{create_table, prepare_catalog_change, drop_table, table_gone}` связывают метаданные с файлами и процессным состоянием. Идентичность хранения — UUID, а не имя таблицы.
5. Существующие читатели сохраняют свои handles и snapshot pins; удаление файлов откладывается до завершения таких читателей.

**5. Фоновое обслуживание и периодические задачи**

1. После записи и при открытии каталога `coordinator-engine/src/background.rs` запрашивает у таблицы `StorageTable::plan_maintenance`.
2. Планировщик размещает `MaintenanceTask` и периодические задачи `scheduler.rs` (`schedule_periodic`, `ScheduledHandle`) в общем ограниченном пуле `Pool`. Каждая задача владеет необходимыми неизменяемыми данными (или `Weak`-ссылками без циклов `Arc`) и освобождает захваченные ресурсы сразу при `stop()`/`Drop`.
3. MergeColumns выбирает и сливает части в `selector.rs`, `merge.rs` и `background.rs`; `MutateTask` применяет mutations, merge выполняет правила TTL, а cleanup удаляет заменённые файлы.
4. `system_logs.rs` (`SystemLogService`) ведёт буферизованные системные таблицы-журналы (в частности `system.client_history` на движке `MergeColumns` с `ORDER BY (user_name, entry_id)` и `TTL recorded_at + INTERVAL N DAY DELETE`) и сбрасывает буфер периодически через `schedule_periodic`, по `SYSTEM FLUSH LOGS`, перед чтением таблицы, при отключении клиента и при закрытии базы.
5. `MaintenanceTask::run` проверяет `Cancel`, публикует результат короткой сменой состояния и может вернуть следующие задачи через `next`.
6. Ошибка или отмена задачи вызывает очистку через обработчик задачи или `discard`. Обычный merge без TTL и cleanup сохраняют логические строки; mutations и TTL применяют объявленные изменения в новом снимке, а существующие читатели сохраняют прежний снимок и порядок строк.

### Сквозные инварианты

- Один публичный `Connection`, один SQL parser, один planning seam и один executor seam; новый обходной маршрут не создаётся ради отдельной возможности.
- Имена разрешаются против снимка каталога statement. Текущая база, временные объекты и настройки принадлежат сессии; каталог, файлы, реестры и лимиты разделяются через `ServerContext` и `FileStore`.
- Изменение пользовательского statement становится видимым на commit/finish выбранного движка. Ошибка оставляет ранее завершённые statements действующими и очищает неопубликованные данные текущего statement; ошибка после пройденного commit point не скрывает уже опубликованное изменение.
- Основной query path передаёт `Block` и `RowSelection` без материализации `Vec<Value>` на каждом операторе. Любая новая горячая операция сохраняет типы, NULL, порядок строк и семантику ошибок.
- Долгие циклы проверяют deadline/cancellation, учитывают память через `MemoryTracker`/`Reservation` и ограничивают буферы. Временные и spill-файлы принадлежат statement или задаче и очищаются на всех выходах.
- Файлы и процессные кеши адресуются через UUID таблицы и `FileStore`. Старые снимки остаются читаемыми, пока существуют их pins или handles.
- Ошибка получает код в месте обнаружения причины и сохраняет его через контекстные обёртки.

### От термина к коду

Это реализационный указатель к [глоссарию](GLOSSARY.md); определения и запрещённые синонимы остаются только в глоссарии.

| Термин | Основные идентификаторы и файлы |
|---|---|
| Playground | `coordinator-playground::{INDEX_HTML, JAVASCRIPT, STYLESHEET}`; `coordinator-cli/src/playground.rs`, `http.rs`, `coordinator-playground/web/` |
| Сессия Playground | `PlaygroundManager` в `coordinator-cli/src/playground.rs`; маршруты `/play/session` в `http.rs`; SQL-состояние в `SqlEngine` |
| Импорт в Playground | `upload_playground_file` в `coordinator-cli/src/http.rs`; консольная команда `import` в `console.rs`; табличная функция `file` в `coordinator-functions` |
| Data skipping index | `IndexDef`, `SkippingIndex` в `coordinator-catalog`; `IndexFilter` в `coordinator-storage`; `skip_index.rs` и `part/skipping.rs` в MergeColumns |
| Гранула | `Settings::index_step`; `PartWriter::write_granule`; чтение в `coordinator-storage-mergecolumns/src/scan.rs` |
| Блок индекса | `SkippingIndex::granularity`; `part/skipping.rs`; `IndexPruning` в `coordinator-storage/src/table.rs` |
| Строка подключения | `coordinator-cli/src/connection_string.rs` |
| База данных | `DatabaseId`, `DatabaseInfo`; `AtomicCatalog`; `DatabaseDir` |
| Каталог хранения | `DatabaseDir`, `FileStore`, `DiskRegistry`; `DirectoryLock` |
| Сравнительный бенчмарк | `benchmarks/runner/`, `benchmarks/scenarios/`, `benchmarks/results/` |
| Сценарий бенчмарка | Определения в `benchmarks/scenarios/`; проверка эквивалентности в `benchmarks/runner/` |
| Наблюдаемая пиковая память запроса | `MemoryTracker`, `Reservation`; настройки запроса в `coordinator-exec/src/settings.rs`; измерение участников в `benchmarks/runner/` |
| Блок выполнения | `BlockCursor`, `StreamBlock`; `Block`, `ColumnBuffer` в `coordinator-columns` |
| Selection | `RowSelection`, `RowIndices` в `coordinator-columns/src/block.rs`; `eval_block` в `coordinator-expr` |

## Границы и совместимость

- Проект находится на стадии MVP. Определи допустимые изменения хранения и необходимые проверки.

## Жизненный цикл данных и организация локального хранения

Определения TTL таблиц и столбцов MergeColumns хранятся в метаданных таблицы как канонический SQL. Планировщик проверяет временные выражения на детерминированность и компилирует их вместе с условиями отбора строк и вызовами агрегатных функций. Каждая часть данных хранит канонические идентификаторы правил, необязательные временные границы в наносекундах, кодек и диск. Обслуживание вычисляет правила с одной временной меткой на всё слияние после согласования схемы и применения масок удаления. Удаление строк и очистка столбцов по истечении TTL выполняются в пределах выходных гранул; свёртка удерживает одну группу по первичному ключу и состояния её агрегатных функций. Очистка по TTL асинхронна, поэтому обычный `SELECT` может возвращать строки с истёкшим TTL до их слияния.

Локальное хранение упаковано в SQLite-подобные сегментированные файлы `data-1.cdb`, `data-2.cdb`, … (по умолчанию рядом с бинарником `coordinator-db`, без подпапки `data/` и без отдельного файла истории). История команд интерактивного клиента хранится в реальной `MergeColumns`-таблице `system.client_history` с настраиваемым `TTL` (по умолчанию 30 дней) и буферизованным фоновым сбросом (настройки `<client_history>` в `config.xml`, ручной сброс — `SYSTEM FLUSH LOGS`). Как только сегмент достигает порога `max_segment_size` (по умолчанию 1 GiB), автоматически создаётся следующий сегмент; эксклюзивная OS-блокировка `flock` удерживается прямо на `data-1.cdb`. Внутри контейнера метаданные защищены двойным чередующимся суперблоком (слоты A/B с CRC32C) и встроенным WAL, а колонки MergeColumns хранятся крупными сплошными экстентами и читаются lock-free одним `pread` через `SegmentPool`. Дополнительные локальные диски совместно используют кеши базы данных и удерживаемые снимки через единое файловое хранилище с маршрутизацией. Настройка таблицы `storage_policy` выбирает том для новых частей данных. Перемещение по TTL включает копирование целых частей во временные места назначения, надёжное сохранение намерения на основном диске, публикацию метаданных в месте назначения и последующее удаление исходных данных. При запуске система согласует незавершённые намерения и никогда не удаляет исходные данные, если данные в месте назначения отсутствуют. Блочные кодеки ZSTD и LZ4 используются наряду с несжатыми блоками.

Ограничения `UNIQUE` и `FOREIGN KEY` поддерживаются на Memory-таблицах без вытеснения строк или байтов. Координатор ограничений в общем кеше хранит определения по UUID, прямые и обратные индексы ключей и statement-блокировки связанного графа. Все изменения statement подготавливаются до публикации, проверяются вместе с каскадами, затем записываются одной завершённой группой в `memory_groups.bin`. Только после синхронизации группы версии таблиц переключаются под общей блокировкой. При открытии сначала восстанавливаются базовые snapshots, затем групповые записи, затем обычные хвосты `memory.bin`.

Словари — отдельные сохраняемые объекты с собственными UUID в `metadata/<database>/dictionaries/`. Источником может быть постоянная Memory-таблица с `UNIQUE`; ссылка на источник сохраняется по UUID, поэтому переименование не меняет идентичность. Табличная функция `dictionary(name)` читает источник через обычный scan с проекцией в одном снимке statement.

Векторные индексы `vector_similarity` хранят неизменяемые дисковые HNSW-графы и точные исходные векторы `Float32`, `Float64` или `BFloat16` отдельными блоками частей MergeColumns. Граф поддерживает квантование `f64`, `f32`, `f16`, `bf16`, `i8` и `b1`, а rescore сохраняет исходную точность колонки. Векторы адресуются по row ID внутри блока, а их байты входят в учёт памяти общего LRU-кэша и лимит `max_server_memory`. При вставке и слиянии графы создаются только для новой части; `REALIZE INDEX` выполняется как durable background mutation с ожиданием через `wait_for_mutations`. Отсутствующие, устаревшие или повреждённые блоки не используются, а удалённые row ID отбрасываются без отключения графа всей части. HNSW-поиск независимых блоков выполняется параллельными задачами запроса через изолированные search view над общими неизменяемыми байтами. Кандидаты получают точные расстояния до фильтрации, проходят post-filter и глобальный top-k по адресам `(part, row)`; только после этого читаются остальные выходные колонки выбранных строк, сгруппированные по частям и гранулам. Режим `auto` оценивает селективность фильтра по ограниченному снапшотному образцу, выбирает точный prefilter при оценке не более 1% либо selectivity-aware ANN, удваивает candidate limit при нехватке результата и после исчерпания графов делает точный prefilter. В candidate path точного prefilter предикат выполняется на уровне части до чтения векторов и вычисления расстояний. Поэтому `auto` возвращает полный `LIMIT`, если существует достаточно подходящих строк; явный `postfilter` сохраняет фиксированный candidate limit. `EXPLAIN` показывает стратегию, оценку селективности и число раундов. Для `QBit` top-k вычисляется только по нужным битовым плоскостям и stride-группам, после чего полные строки читаются из гранул кандидатов.

Полнотекстовые индексы `full_text` хранят версионированные неизменяемые inverted-index блоки и статистики терминов отдельно в частях MergeColumns. Исходный текст внутри индекса не дублируется, row ID читается через fast field, а загруженные документы используют компактные числовые term ID и прямую адресацию для плотных блоков. Поисковые блоки (`vector_similarity` и `full_text`) хранятся в выделенных шардах `PartCache::search` с single-flight дедупликацией загрузок, чтобы не вытесняться из-за предела метаданных. `bm25(column, query)` распознаётся планировщиком в форме `ORDER BY ... DESC LIMIT N`; глобальные статистики доступных блоков снапшота собираются с учётом `primary_ranges` без удержания всех блоков таблицы в RAM одновременно. Независимые задачи загружают блоки по требованию через `PartCache`, фильтруют удалённые строки по delete mask, вычисляют оценки, применяют post-filter и глобальный top-k, после чего materialization читает только строки-победители. Временный точный индекс используется только для отсутствующих или повреждённых индексных блоков. `rrf_score(rank[, rank_constant])` вычисляет вклад одной ranked-ветки; гибридный запрос объединяет независимые текстовые и векторные CTE через `UNION ALL`, суммирует вклады по идентификатору строки и выводит обе поисковые стадии и RRF в `EXPLAIN`.

Каждый `INSERT` MergeColumns публикует все свои части одной сменой snapshot. До завершения statement части остаются временными; durable pending/committed-запись при повторном открытии либо удаляет всю незавершённую группу, либо сохраняет всю зафиксированную. Физический PITR-журнал (`<recovery_journal>`) выключен по умолчанию, а при явном включении записывает операции `FileStore`, снапшоты новых файлов (читая их через `StoreFile`) и фактический порядок commit statement и фоновых задач. Команды `coordinator-db backup` и `restore` работают offline под блокировкой `data-1.cdb`: `backup` выполняет checkpoint контейнера и копирует сегменты `data-1.cdb`, `data-2.cdb`, …, а `restore` разворачивает сегменты и при наличии `--journal` применяет группы до выбранного Unix- или RFC 3339-времени, затем запускает обычное recovery. Временные файлы сортировки/агрегации (`tmp`) и рабочие файлы Playground создаются лениво в системной временной папке ОС.

HTTP и native TCP проверяют пользователя до создания SQL-соединения и применения выбранной базы. Сервер один раз открывает общий `ServerContext` с каталогом, файловым хранилищем, реестрами и планировщиком; сессии лишь клонируют его `Arc`-ссылки. HTTP использует постоянный пул воркеров с одной SQL-сессией на воркер и полностью сбрасывает её через `reset_for_request` перед каждым запросом, а native TCP сохраняет сессию на соединение. Общий `users.xml` загружается при запуске независимо от включённого HTTP. Без настроенных пользователей допускается только anonymous `default` с пустым паролем. Необязательный `<select>` без `<roles>` задаёт read-only allow-list пользовательских таблиц, представлений и словарей (без прав записи, DDL и `SYSTEM`); системный каталог остаётся доступным, при этом без права `SYSTEM` таблицы `system.client_connections` и `system.running_queries` показывают только строки текущего пользователя, а `system.client_history` требует явного доступа. Без `<roles>` и `<select>` доступ полный. Авторизация применяется единообразно к обычным и потоковым форматированным `INSERT`, подзапросам в мутациях, `CTAS`, `CREATE VIEW`, `DESCRIBE`, `SHOW CREATE`, `EXISTS` и внешним источникам (`url()`, `file()`, `filesystem()`). В сетевом режиме `url()` блокирует приватные и loopback-сети (link-local и cloud metadata блокируются всегда), а `protobuf_schema_directory` ограничен каталогом `user_files` базы данных. Планировщик получает подтверждённое имя пользователя и одну политику для всех вложенных источников. Встраиваемая библиотека работает как `default` с полным доступом. `viewIfPermitted` выбирает `ELSE` только по коду `ACCESS_DENIED`, сохраняя остальные ошибки основной ветки.

## Блочное выполнение запросов

Основной query path использует блочный `BlockCursor`: колонки разделяются через `Arc`, выражения вычисляются через `eval_block`, а Filter, Project и Join работают с selections без построчного копирования. Memory отдаёт существующие `ColumnBuffer`, MergeColumns декодирует гранулы прямо в типизированные `Vec<T>`. Aggregate получает `step_block` и batch по `group_ids`; Limit, Distinct, SetOp, full/Top-N sort, materialized и recursive CTE, Window и inner/outer hash join имеют блочные пути. Parallel root и exchange передают блоки, а generic GROUP BY вычисляет ключи и аргументы без промежуточного `Row`. External sort/aggregation буферизуют evaluated blocks и создают `Value` только в кодеке дисковых run. Плотные числовые kernels используют мономорфные срезы, `UInt64` sum — NEON на aarch64, а `Float64` sum/avg — независимые частичные суммы с развёрткой цикла. Остаток unsigned на постоянный делитель вычисляется через `fastdivide` или маску степени двойки, смешанные float/unsigned операции сохраняют типизированные selections, а булевы маски читаются пакетно через `Column::truths`. Строковые offsets начинаются с `u32` и переходят к `u64` после 4 GiB. Обычные `VIEW`, производные таблицы и нерекурсивные CTE с одной ссылкой встраиваются внешним планом без промежуточной буферизации; CTE с несколькими ссылками вычисляется один раз и материализуется. Проекции только чтения пропускают `WHERE` в scan с key-range и `PREWHERE`. Плотные числовые kernels поддерживают смешанные unsigned/float типы без универсального `Value` на строку. Точные квантили хранят типизированные массивы и используют частичный выбор по возрастанию уровней, `min`/`max` и `argMin`/`argMax` выбирают экстремум прямым сканированием числовых срезов, а оконные агрегаты с неподвижным началом рамки пополняют прежнее состояние только новым хвостом. Bounded Top-N отсекает кандидатов до материализации, сравнивает плотные числовые и строковые ключи напрямую и объединяет lane states одним `select_nth`; оконные результаты хранятся непрерывными колонками с общим буфером аргументов агрегата. `sum(CASE WHEN ... THEN value ELSE 0 END)` без других модификаторов компилируется в filtered sum; плотные группировки вычисляют условие до аргумента и обновляют состояния только для выбранных строк. Неподдерживаемые редкие операторы и выражения используют совместимый `RowCursor` через единый `RowBlocksCursor`. Подробные границы миграции описаны в [ADR 0003](adr/0003-block-execution.md).

Для простых группировок применяются специализированные direct/flat/arena hash tables и плотные multi-group состояния `count`, `sum`, `avg`, `min`/`max`. Одиночные числовые ключи хранятся в плотных массивах без `Vec<Value>` на группу. Parallel workers передают эти состояния без сериализации; небольшое число групп сливается напрямую, а при большом числе групп используется 256 независимых hash-партиций. Сохранённые сериализованные ключи и их хеши используются повторно, а память резервируется пакетами на блок и партицию. Небольшие direct-indexed partial states сливаются без 256 разреженных таблиц, а повтор ключа предыдущей строки не требует нового хеширования. External aggregation использует те же плотные состояния при чтении независимых spill-партиций. `GROUP BY` без агрегатов переписывается в `Distinct`, а для одиночного `UInt64` ключа локальная и глобальная дедупликация используют direct-index и блочный вывод. Некоррелированный `IN` материализует правую сторону один раз и проверяет целую колонку через типизированное хеш-множество. Hash join строит цепочки build-строк за один проход, поддерживает INNER/LEFT/RIGHT/FULL/SEMI/ANTI, применяет runtime min/max integer keys и не материализует неиспользуемые агрегатом выходные регистры. По числу строк snapshot выбирается меньшая build-сторона с обменом LEFT/RIGHT и восстановлением исходной схемы; INNER/LEFT/RIGHT probe идёт параллельно. Для достаточно большого INNER JOIN с одним integer-ключом, строковым group key на build-стороне и агрегатами только над probe-колонками используется fused JOIN→Aggregate: build-строки получают коды групп из общего словаря, плотный диапазон ключей использует direct-index, а параллельные partial states сливаются по тем же group id без материализации соединённых блоков. MergeColumns выделяет безопасный PREWHERE только если весь conjunctive WHERE состоит из сравнений над stored columns: remaining columns не открываются для гранулы без survivors, а частично подошедшая гранула компактируется с учётом delete mask и row candidates сразу после их чтения. Файлы частей читаются read-only, StreamReader использует read-ahead 1 MiB, morsels одного запроса разделяют дескрипторы, а PartCache хранит полностью разобранные marks в 32 LRU-шардах. Настройка `uncompressed_cache_bytes` включает отдельный шардированный LRU разжатых блоков с учётом в server memory. `LowCardinality` сохраняет dictionary и коды; сравнения вычисляются на уникальных кодах или парах кодов без логического значения на каждую строку. Колоночный `CODEC(...)` поддерживает lossless `Delta`, `DoubleDelta`, `Gorilla`, `T64` перед `NONE`/LZ4/Zstd. Скан сообщает фактический порядок строк: для одной упорядоченной части совпадающий `ORDER BY` не запускает сортировку, а операторы пробрасывают порядок через фильтр, проекцию, limit и parallel merge. `QueryStream` отдаёт типизированные блоки; HTTP json_lines экранирует имена один раз и записывает примитивные значения прямо из колонок, а остальные форматы по-прежнему используют row-адаптер.
