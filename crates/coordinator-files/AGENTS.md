# coordinator-files

## Граница

Crate реализует файловое хранилище (`FileStore`, `StoreFile`), сегментированный контейнер `ContainerStore` (`data-1`, `data-2`, ...), блокировку каталога `DirectoryLock`, многодисковую маршрутизацию `DiskRegistry`, общие кеши `StoreCaches`, `MemFiles` и опциональный физический PITR-журнал `RecoveryFiles`.

## Входные точки

- `src/store.rs`: нейтральные контракты `FileStore`, `StoreFile`, `DiskSpace`, `QueryIo`.
- `src/container/mod.rs`: `ContainerStore`, `SegmentPool`, lock-free `ContainerReadFile` и slab-запись `ContainerWriteFile`.
- `src/container/format.rs`: бинарные форматы двойного суперблока (`CDBDAT01`), заголовка сегмента (`CDBSEG01`), чекпоинта (`CDBCHK01`) и встроенного WAL (`CDWL`) с `crc32c`.
- `src/container/allocator.rs`: `ExtentAllocator` — best-fit аллокатор с объединением соседей и автоматическим переключением сегментов на границе `max_segment_size` (по умолчанию 1 GiB).
- `src/container/tree.rs`: иерархическое дерево директорий и таблица инодов с O(depth) `list`/`rename_dir` и O(1) `hard_link`.
- `src/database.rs`, `src/lock.rs`: `DatabaseDir` и эксклюзивный OS `flock` прямо на `data-1`.
- `src/disks.rs`, `src/config.rs`: маршрутизация нескольких дисков, томов и политик хранения.
- `src/recovery.rs`: опциональный физический PITR-журнал и `restore_groups`.

## Инварианты

- Все данные и метаданные базы хранятся в файлах `data-1`, `data-2`, …; отдельный файл `LOCK` и подпапки `metadata/` / `store/` на ОС не создаются.
- При превышении `max_segment_size` (по умолчанию 1 GiB) автоматически создаётся следующий сегмент `data-N`; одиночные файлы крупнее порога разбиваются на сплошные экстенты между соседними сегментами.
- Строгий порядок блокировок в `ContainerStore`: `wal_io` → `state` → `inode.body` → `pool` (циклы запрещены).
- `ContainerReadFile` для неизменяемых файлов (`write_handles == 0`) выполняет прямой lock-free `pread` без захвата `state` и без `open(2)`.
- Список свободных экстентов на старте перестраивается детерминированно из живых экстентов чекпоинта и WAL (самовосстанавливающийся аллокатор).
- `DirectoryLock::drop` сбрасывает буфер WAL контейнера до снятия OS-блокировки с `data-1`.
