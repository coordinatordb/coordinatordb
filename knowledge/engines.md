# Table engines

An engine owns the storage and publication of a table's rows. The SQL layer
binds types, expressions and constraints; the storage layer selects the
engine through a registry and calls its table contract. MergeColumns is the
default, including for in-memory connections. Memory must be selected
explicitly, except for temporary tables.

## Creating tables

```sql
CREATE TABLE events(id UInt64, category String, amount Int64)
ENGINE = MergeColumns ORDER BY (category, id);

CREATE TABLE recent(id UInt64, text String)
ENGINE = Memory SETTINGS max_rows = 100000;
```

`ENGINE`, its arguments, sorting keys, primary keys and settings are one
storage clause. The registry validates that clause and every column type
before creating storage. `SHOW CREATE TABLE` and `system.table_catalog.engine_clause`
show the bound engine and its recorded settings.

A sorting key orders physical parts; it does not enforce uniqueness or
promise query result order. A primary key is a prefix of the sorting key,
used for pruning. Add `ORDER BY` to a query when its row order matters.

Temporary tables are session-local and disappear at session end. A Memory
table in a persistent database retains its definition and journal-backed rows
across restart. MergeColumns retains both definition and parts.

## Identity and layout

Every persistent table has a UUID, independent of its database and name.
Canonical `CREATE TABLE ... UUID` SQL lives at
`metadata/<database>/<table>.sql`. Data lives at
`store/<uuid-prefix>/<uuid>/`, where the prefix is the first three characters
of the UUID. File components derived from SQL names are percent-encoded.
A rename changes metadata; it preserves the UUID and data directory.

Views store `CREATE VIEW creation_database._ UUID ...` in their metadata file.
The file path and UUID identify the view; the header schema retains the session's
database at creation, including after a move to another database. IN resolves
columns and CTEs before using that lexical database for an unqualified table.
A constant view does not require its creation database to remain present.

`SHOW CREATE VIEW` displays the current owner and name, but currently leaves
ambiguous IN identifiers unqualified. Recreating that text in another database
can require explicit qualification; execution of the stored view keeps its
original resolution context.

Database definitions use `metadata/<database>.sql`. The catalog writes a
temporary file, synchronizes it and publishes it by atomic rename. Immutable
catalog snapshots share maps; reads do not copy all table definitions.
Column DDL compares the UUID and metadata revision it prepared against the
current definition before publishing its change.

`DROP DATABASE default` is allowed. A session keeps its selected name after a
drop: `current_database()` still returns that name, while unqualified database
operations fail with `UNKNOWN_DATABASE` until the name is recreated. Startup
recreates a missing `default` with a new UUID. Database name and UUID lookups
use immutable indexes shared by snapshots.

Dropping `system` is refused with `READ_ONLY` to protect registered builtin
tables.

Dropped objects leave records in `metadata_dropped/`. Physical removal waits
for the configured delay and for readers to release their versions. `SYNC`
waits for reader release and removal. Startup resumes deferred cleanup.

## MergeColumns

MergeColumns stores sorted immutable column parts with sparse primary-key
marks, compressed blocks and checksums. Inserts form bounded blocks and
sort each block by the sorting key. Reads project the required columns and
prune granules outside usable primary-key ranges. The full query predicate
still checks the returned rows.

Parts publish through atomic directory changes. Readers retain the part
version they opened; inserts, mutations and merges publish newer versions.
Each full INSERT block publishes before the statement ends. If a later row fails,
the statement returns an error, keeps those published blocks, and discards only
the pending block. Replaced parts stay readable until their readers finish and
their retention time expires. Background maintenance chooses bounded merges;
`OPTIMIZE TABLE` requests maintenance explicitly and `FINAL` requests a complete
merge of eligible parts.

| Setting | Default | Meaning |
|---|---:|---|
| `index_step` | 8192 | Rows per primary-index granule; 1–1048576 |
| `max_insert_batch_rows` | 1048449 | Maximum rows buffered into an inserted part |
| `part_limit` | 3000 | Part count at which insertion is refused |
| `max_merge_parts` | 100 | Maximum input parts of one merge |
| `max_merge_bytes` | 161061273600 | Maximum input size of a merge with available worker capacity |
| `max_merge_bytes_when_busy` | 1048576 | Maximum background merge size when worker capacity is exhausted |
| `merge_min_free_slots` | 8 | Worker-capacity threshold for reducing merge sizes |
| `min_compression_block_size` | 65536 | Block size at which a granule can start a new block |
| `max_compression_block_size` | 1048576 | Maximum compressed-input block size |
| `sync_on_insert` | 0 | Synchronize inserted part and mutation files before publication |
| `sync_on_rename` | 0 | Synchronize the table directory after part renames |
| `old_parts_retention` | 480 | Seconds replaced parts remain after their readers finish |
| `max_broken_parts` | 100 | Maximum broken-part count accepted during recovery |
| `max_broken_parts_bytes` | 1073741824 | Maximum broken-part bytes accepted during recovery |
| `mutation_history_size` | 100 | Finished mutation records retained for inspection |
| `merge_ttl_delay` | 14400 | Minimum seconds between lifecycle rewrites of one part |
| `merge_recompress_delay` | 14400 | Minimum seconds between recompression-only rewrites |
| `storage_policy` | default | Policy selecting the default volume for new parts |

The synchronization settings control power-loss durability of recently
published data. Metadata publication always synchronizes its files.
Invalid settings fail before changing a table. Duplicate settings take the
last supplied value after each value has been checked.

## Lifecycle rules

MergeColumns supports temporal TTL on tables and columns. Expiration is evaluated during physical merges, not by a per-row timer. An ordinary SELECT can therefore return expired values until their part is rewritten; add an explicit time predicate when reads must exclude them immediately. `OPTIMIZE TABLE ... FINAL` forces lifecycle processing, and `CHANGE TABLE ... REALIZE TTL` runs it as a waitable, cancellable durable mutation.

```sql
CREATE TABLE events(
    happened DateTime,
    tenant UInt64,
    kind String,
    payload String TTL happened + INTERVAL 7 DAY,
    total Int64 DEFAULT 1
)
ENGINE = MergeColumns
ORDER BY (tenant, happened)
TTL happened + INTERVAL 7 DAY DELETE WHERE kind = 'debug',
    happened + INTERVAL 30 DAY GROUP BY tenant SET total = sum(total),
    happened + INTERVAL 90 DAY TO VOLUME 'cold_volume',
    happened + INTERVAL 180 DAY RECOMPRESS CODEC(ZSTD(5))
SETTINGS merge_ttl_delay = 14400, storage_policy = 'default';
```

Table rules run in declaration order. `DELETE` accepts an optional `WHERE`. Rollup requires a stored-column primary-key prefix and at least one aggregate `SET` assignment; it holds one group in memory and can combine groups across input parts. Aggregate `FILTER` and `DISTINCT` follow ordinary aggregate evaluation. Column expiration replaces values with the data-type default, eliminating a column's files when every value expires. Recompression and moves require every visible row in a part to be due. `TO DISK` names a disk directly; `TO VOLUME` selects the disk with the most free space in declaration order.

`CHANGE TABLE ... MODIFY TTL` replaces table rules, `REMOVE TTL` stops future processing without restoring values, and `MODIFY COLUMN ... REMOVE TTL` removes one column rule. Rule changes affect existing parts during later maintenance or explicit materialization. A merge started under an older metadata revision is not published.

Local disks, volumes and policies are configured in `config.xml`. The default disk uses `data_dir`; additional paths resolve relative to the configuration file. `default_policy` selects the volume used by tables whose `storage_policy` is `default`. Moves use durable intents on the default disk and recover unfinished copies at startup.

## Векторный поиск и фильтры

`vector_similarity('hnsw', metric, dimensions[, quantization, connectivity, expansion_add])` создаёт дисковые HNSW-блоки внутри частей MergeColumns. Поддерживаются квантование `f64`, `f32`, `f16`, `bf16` (по умолчанию), `i8` и `b1`; точный rescore использует исходный скалярный тип колонки. Новые и сливаемые части строят только собственный граф, а удалённые строки исключаются по маске без точного перебора всей старой части.

```sql
SELECT id, content
FROM documents
WHERE category = 'engineering'
ORDER BY cosine_distance(embedding, [0.1, 0.2])
LIMIT 10
SETTINGS vector_search_filter_strategy = 'auto',
         hnsw_candidate_list_size_for_search = 256;
```

`hnsw_candidate_list_size_for_search` управляет компромиссом recall/latency прямо в запросе. `vector_search_filter_strategy = 'prefilter'` даёт точный поиск, `'postfilter'` — фиксированный ANN oversampling через `vector_search_index_fetch_multiplier`. По умолчанию `'auto'` оценивает селективность по ограниченному образцу снапшота: при оценке не более 1% выбирается точный prefilter, иначе начальный candidate limit учитывает селективность. При нехватке глобального top-k лимит по блокам удваивается; после исчерпания графов выполняется точный prefilter. Поэтому `auto` возвращает `LIMIT` строк, если фильтру соответствует достаточно строк. `EXPLAIN` сообщает выбранную стратегию, оценку и число раундов поиска.

Для построения индекса на существующих больших частях `CHANGE TABLE documents REALIZE INDEX embedding_search SETTINGS wait_for_mutations = 0` сразу возвращает управление; состояние и ошибки видны в `system.table_changes`. Ненулевое `wait_for_mutations` ожидает завершения. `part_cache_bytes` ограничивает удерживаемые дисковые индексные блоки, они также учитываются в `max_server_memory`, а candidate/materialization buffers — в `max_query_memory`.

## Полнотекстовый и гибридный поиск

`full_text('simple')` создаёт inverted index для одной хранимой колонки `String`. Необязательные параметры `k1` и `b` задают BM25 и по умолчанию равны `1.2` и `0.75`.

```sql
CREATE TABLE documents(
    id UInt64,
    category String,
    content String,
    embedding Array(Float32),
    INDEX content_search content TYPE full_text('simple'),
    INDEX embedding_search embedding TYPE vector_similarity(
        'hnsw', 'cosine_distance', 1536)
) ENGINE = MergeColumns ORDER BY id;

SELECT id, content
FROM documents
WHERE category = 'engineering'
ORDER BY bm25(content, 'columnar database') DESC
LIMIT 10;
```

`bm25` поддерживается только как единственный ключ `ORDER BY ... DESC LIMIT N` над колонкой с подходящим индексом. Остаточный `WHERE` применяется после вычисления оценки и до глобального top-k. Запрос выполняет полнотекстовый синтаксический разбор, включая фразы и булевы условия. Индекс не дублирует исходный текст: row ID хранится в fast field, а статистики загруженных документов используют компактные числовые term ID. Поисковые блоки кешируются отдельно от секций метаданных. Для повреждённых, устаревших или удаляемых частей используется точный fallback.

Reciprocal-rank fusion объединяет любое число независимых ranked-источников. Каждая ветка сначала ограничивает результаты, затем получает однобазовый `row_number`; `rrf_score(rank, 60)` суммируется по общему идентификатору:

```sql
WITH text_hits AS (
    SELECT id, bm25(content, 'columnar') AS relevance
    FROM documents ORDER BY relevance DESC LIMIT 20
),
text_ranked AS (
    SELECT id, row_number() OVER (ORDER BY relevance DESC) AS rank
    FROM text_hits
),
vector_hits AS (
    SELECT id, cosine_distance(embedding, [0.1, 0.2]) AS distance
    FROM documents ORDER BY distance ASC LIMIT 20
),
vector_ranked AS (
    SELECT id, row_number() OVER (ORDER BY distance ASC) AS rank
    FROM vector_hits
),
ranked AS (
    SELECT id, rank FROM text_ranked
    UNION ALL
    SELECT id, rank FROM vector_ranked
)
SELECT id, sum(rrf_score(rank, 60)) AS score
FROM ranked
GROUP BY id
ORDER BY score DESC
LIMIT 10;
```

Вектор запроса в примере сокращён; фактическая размерность должна совпадать с индексом. `EXPLAIN` показывает full-text и vector candidate stages, число кандидатов, строк после post-filter, materialization granules и стадию `Fusion: reciprocal rank`.

## Memory

Memory stores immutable column blocks in RAM, sharing versions with readers.
An INSERT buffers its columns privately and publishes them at statement
completion. A failed statement discards its unpublished columns. Queries never
read the persistence file.

Each persistent table owns `store/<uuid-prefix>/<uuid>/memory.bin`: an indexed
base snapshot followed by an append-only journal of complete physical deltas.
Inserted blocks, replacement blocks with cumulative deletion masks, and removed
block IDs preserve INSERT plus cap trimming, multi-block mutations,
settings-driven trimming, and sparse rewrites. Independent table writers append
concurrently and share per-database group synchronization; each RAM version
changes only after its own record is durable.

`OPTIMIZE TABLE [FINAL]` rewrites sparse blocks and compacts the live base into
`memory.bin.tmp`, copies later journal frames under the table commit lock,
synchronizes the temporary file, and atomically renames it. Background maintenance
requests the same compaction when journal bytes reach `max(256 MiB, base bytes)`.
Base serialization does not block readers, INSERT, mutations, or sparse rewrites;
cancellation before rename leaves the old file authoritative. Recovery removes a
stale temporary file, decodes indexed blocks and bounded journal look-ahead in
parallel, and applies deltas in commit order without evaluating SQL. It truncates
only an incomplete final frame and rejects a missing file or complete corrupt
record with its precise format, checksum, or decompression error.

| Setting | Default | Meaning |
|---|---:|---|
| `min_rows` | 0 | Minimum retained rows when a row cap is active |
| `max_rows` | 0 | Row cap; zero disables it |
| `min_bytes` | 0 | Minimum retained bytes when a byte cap is active |
| `max_bytes` | 0 | Byte cap; zero disables it |

Caps remove whole oldest blocks after publication. A statement's new block
is retained, so a large INSERT can exceed a cap. A nonzero minimum requires
a maximum at least as large. `CHANGE TABLE ... MODIFY SETTING` validates the
new limits before applying them.

Memory supports column changes, mutations, `DELETE FROM`, `UPDATE`, parallel
scans, and temporal TTL (`DELETE` with optional `WHERE`, plus column expiration
to the column's data-type default). Expiration runs during background
maintenance, `OPTIMIZE TABLE`, and `CHANGE TABLE ... REALIZE TTL`; `GROUP BY`,
`TO DISK`, `TO VOLUME`, and `RECOMPRESS` rules are refused, and TTL cannot be
combined with `UNIQUE` or `FOREIGN KEY` constraints. Blocks retain their
historical schemas across column ALTER. Temporary tables and
`Connection::open_in_memory()` do not create a journal and retain their
session-local behavior. There is no sorting key.

Memory also enforces `UNIQUE` and `FOREIGN KEY` when no row or byte cap or TTL
is active.
A parent key must be declared UNIQUE separately from the sparse sorting key.
Composite foreign keys skip checking when any child component is NULL; NULLs in
UNIQUE keys are distinct. `NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`, and
`SET DEFAULT` are supported across acyclic relation chains. Self-references,
cycles, referential actions on generated-column tables, computed SET DEFAULT
expressions, and MergeColumns constraints are refused during DDL.

All constrained versions of one statement are prepared and checked before any
publication. A single completed record in `memory_groups.bin` makes the whole
change durable before RAM publication, including cascades to tables not directly
written by the statement. Recovery applies base snapshots, then completed group
records, then ordinary journal tails. Constraint indexes use stable block/row
identities and are replaced in the same group commit.

## Changes and snapshots

```sql
SET wait_for_mutations = 2;
CHANGE TABLE events UPDATE amount = amount + 1 WHERE category = 'news';
CHANGE TABLE events DELETE WHERE amount < 0;
DELETE FROM events WHERE id = 7;
SELECT database_name, table_name, mutation_id, is_complete FROM system.table_changes;
```

The planner binds predicates and assignments once. A mutation records its
program and the version it applies to, then rewrites or masks rows through
its engine. `wait_for_mutations` controls whether the statement waits. A failed
background mutation keeps its failure in `system.table_changes`; cancellation
uses `KILL MUTATION`.

Reads pin a version for the statement. An INSERT reading its own table sees
the initial snapshot, so it appends that source once. Table-local publication
allows independent tables to write concurrently. Catalog DDL uses catalog
locks and metadata revisions rather than a server-wide writer gate.

## Резервное копирование и PITR

`coordinator-db backup --path data --to backup` останавливает запись через блокировку каталога и создаёт новую базовую копию. Существующий каталог назначения не перезаписывается. Для восстановления на момент времени используется физический журнал завершённых statement и фоновых задач:

```console
coordinator-db restore --from backup --path restored --at '2026-12-01T12:00:00Z'
coordinator-db restore --from backup --path restored-latest --journal data/recovery
```

Первая команда разворачивает только базовую копию без replay, вторая дополнительно применяет свежий журнал исходного каталога. Устаревшие группы в backup не копируются. `--at` принимает RFC 3339 или Unix-наносекунды; момент не может предшествовать базовой копии. После replay база открывается через обычное recovery. Незавершённые на момент сбоя группы не применяются, а повреждённые части MergeColumns карантинятся по настройкам `max_broken_parts` и `max_broken_parts_bytes`.

## Engine contracts

`coordinator-storage` defines `StorageEngine`, `StorageTable`, `StorageSession`,
`ReadCtx` and `WriteCtx`. `coordinator-catalog` defines the immutable
`TableDef`, its `StorageBinding` and capability requirements. The registry
binds engine names and validates definitions before storage is created.

| Capability | Contract |
|---|---|
| `Persistence` | Table rows survive a process restart |
| `SortingKey` | The engine supports sorting keys and key-range pruning |
| `AlterColumns` | Column definitions can change |
| `AlterSettings` | Stored engine settings can change |
| `ParallelScan` | A scan can split into independent reader tasks |
| `Mutations` | The engine can apply native ALTER mutations |
| `LightweightDelete` | The engine can publish deletion masks |
| `TextIndex` | Полнотекстовые индексы зарегистрированных видов |

A refusal is selected from its known cause and keeps its permanent error
code. An unrecognized engine returns `UNKNOWN_STORAGE`; an invalid argument,
unknown setting or unsupported type receives its specific registry code.

`StorageEngine` owns definition validation and table lifecycle:

| Hook | Purpose |
|---|---|
| `name`, `capabilities`, `stores_type` | Declare the engine's name and supported operations and types |
| `validate`, `validate_settings_change`, `recorded_settings` | Check and normalize the storage clause |
| `own_files` | Declare whether a table needs its UUID data directory |
| `create_table`, `drop_table`, `table_gone` | Create storage, begin a logical drop and release final engine state |
| `recover`, `prepare_catalog_change` | Reconcile persistent engine state with loaded or changing metadata |
| `open_table` | Build a table handle in a session's engine state |

`ReadCtx` and `WriteCtx` expose the data directory's `FileStore`. Shared
filesystem caches hold engine versions; a session's `EngineState` holds
connection-local table handles. `StorageSession` pins readers, enrolls
written tables, and runs statement finish or abort hooks. It clears its open
handle cache at statement end so later statements resolve current metadata.

`StorageTable` operates on logical rows:

| Hook | Purpose |
|---|---|
| `def` | Return the bound table definition |
| `scan` | Open a cursor over the requested columns and key ranges |
| `append` | Add a typed logical row to this statement's pending write |
| `prepare_statement`, `finish_statement`, `rolled_back` | Prepare, publish, or discard pending rows |
| `statistics`, `total_rows`, `total_bytes` | Return available counts without scanning rows |
| `parallel_scan` | Return independent scan tasks over one pinned version |
| `parts`, `part_sizes` | Expose physical-part and per-column sizes |
| `settings_changed`, `schema_changed` | Refresh a handle after validated metadata changes |
| `optimize`, `plan_maintenance` | Request explicit or bounded background work |
| Mutation hooks | Record, install, commit, wait for, inspect or cancel mutation programs |

Every scan row has exactly the declared column count. `ScanRequest.columns`
can leave unread columns as NULL; `None` requests all columns and an empty
list requests no values. `key_ranges` only narrows reads to a superset of
qualifying rows; the executor evaluates the remaining predicate. Computed
columns use the same bound expression planner as INSERT and mutations,
including the table's owning database for background fills.

The query layer converts source values to target types, computes defaults and
materialized columns, checks Nested lengths and enforces named CHECK
constraints before append. False or NULL violates CHECK. Engine hooks never
reparse a statement or derive an error code from message text.

## Testing an engine

Retained SQL workloads run on real MergeColumns and Memory tables, with
explicit ordering where needed. Reference golden fixtures pin external
semantics; randomized models check native inserts, scans and mutations.
Custom-engine tests exercise capabilities, callbacks and statement cleanup.
Fault tests cover catalog publication and recovery, and concurrent DDL tests
verify that a stale revision or renamed object cannot retarget a change.

```console
cargo test -p coordinator-storage
cargo test -p coordinator-storage-memory
cargo test -p coordinator-storage-mergecolumns
cargo test -p coordinator --test engine_conformance
cargo bench -p coordinator --bench workloads
cargo bench -p coordinator --bench concurrency
```
