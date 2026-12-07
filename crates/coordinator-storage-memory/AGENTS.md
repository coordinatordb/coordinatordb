# coordinator-storage-memory

## Граница

Crate реализует persistent Memory: RAM-версии таблиц, неизменяемые колоночные блоки, snapshots/journal, mutations (`CHANGE TABLE ... UPDATE/DELETE`, `UPDATE`, `DELETE FROM`), TTL (`DELETE [WHERE ...]` и колоночный TTL) и атомарные UNIQUE/FOREIGN KEY constraint groups. Общие statement hooks определены в `coordinator-storage`.

## Входные точки

- `src/lib.rs`: `MemoryEngine`, capabilities, создание и порядок recovery.
- `src/table.rs`: per-session handle, scan/append, prepare/finish/rollback, `OPTIMIZE` и `plan_maintenance`.
- `src/store.rs`, `version.rs`: `MemTable`, неизменяемые `Version` и commit path.
- `src/constraints.rs`: связанный граф, statement gate и групповой commit.
- `src/persistence.rs`, `format.rs`: durable файлы и кадры журнала.
- `src/recover.rs`, `snapshot.rs`, `compact.rs`: восстановление и замена базы.
- `src/write.rs`, `mutate.rs`, `ttl.rs`: подготовка новых версий, мутации и TTL.

## Инварианты

- Читатель получает неизменяемый `Arc<Version>` и не ждёт journal encoding или fsync. Новая версия создаётся отдельно и заменяет current короткой операцией под блокировкой.
- Для persistent таблицы кадр записывается и синхронизируется до публикации версии в RAM. Блокировка reader-version не удерживается во время кодирования и дискового I/O.
- Для связанных ограничений все таблицы statement сначала проходят prepare без видимых изменений. Писатели сериализуются через writer-only gate (не блокируя читателей), а читатели связанных таблиц используют общий неизменяемый MVCC-снимок `ConstraintManager::snapshot()` на statement, исключая read→write upgrade deadlock. Одна завершённая запись `memory_groups.bin` становится durable до атомарного переключения всех версий группы и обновления снимка.
- Group commit проверяет, что base каждой таблицы не изменился после prepare, сериализует commit locks в стабильном порядке UUID и публикует группу только после успешного append.
- Recovery соблюдает порядок: базовые snapshots, затем constraint groups, затем обычные хвосты `memory.bin`. Commit sequence не откатывается и не принимает неполный group.
- Rollback очищает staged writes/mutations/truncate, snapshot overrides и guards, не меняя текущую видимую версию. После drop новые публикации запрещены, а старые читатели сохраняют свои версии.
- Возможность relational constraints действительна только для поддерживаемого режима без вытеснения строк/байтов и без TTL. Настройки и capabilities не обещают атомарность там, где движок её не обеспечивает.
- TTL в `Memory` поддерживает `DELETE [WHERE ...]` и колоночный TTL; `GROUP BY`, `TO DISK`, `TO VOLUME` и `RECOMPRESS` отклоняются на валидации. Фоновая задача TTL проверяет поколение схемы `MemTable` перед публикацией, чтобы не применять устаревшие правила после `CHANGE TABLE`.
- Общие таблицы живут в `FileStore::caches` и адресуются UUID. Persistent файлы создаются через `FileStore`, включая recovery instrumentation.

## Маршрут изменения

Изменение записи охватывает prepare, durable append, RAM publication, rollback и recovery вместе. Изменение constraint group сохраняет порядок блокировок и единый commit point. Общий порядок восстановления и его изменения отражаются в `knowledge/CONTEXT.md`.
