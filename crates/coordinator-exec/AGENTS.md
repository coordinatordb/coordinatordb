# coordinator-exec

## Граница

Crate исполняет готовый `Plan`, владеет курсорами, `Runtime`, памятью запроса, параллельными workers и spill. Разрешение имён, авторизация и выбор access path остаются в planner; физическое чтение и публикация — в storage.

## Входные точки

- `src/runner.rs`: `StreamingExecutor` и исчерпывающая диспетчеризация `PlanNode`.
- `src/executor.rs`: `BlockCursor`, `RowCursor` и два адаптера между ними.
- `src/statement.rs`: корни statement, первый pull и deadline checks.
- `src/runtime.rs`: настройки, отмена, процесс запроса, caches и spill-ресурсы.
- `src/ops/`: реализации scan, filter, project, aggregate, join, sort, insert и остальных операторов; `ops/block.rs` выбирает нативный блочный путь.
- `src/memory.rs`, `spill.rs`: ограниченные резервации и внешние runs.

## Инварианты

- Основной путь использует `BlockCursor`, `Block` и `RowSelection`. `RowCursor` предназначен для явно поддерживаемых fallback и внешней совместимости; преобразование сосредоточено в `BlockRowsCursor` или `RowBlocksCursor`.
- Каждый `PlanNode` либо получает реализацию, либо завершается конкретной `INTERNAL_ERROR`. Неверный маршрут не возвращает пустой успешный результат.
- Схема блока и register indexes совпадают с планом. Selection адресует исходные физические строки и не меняет логический порядок без узла плана, который это выражает.
- Каждый pull и каждый длинный материализующий цикл проверяет deadline/cancellation. Новые удерживаемые буферы учитываются через `Reservation`; spill и временные файлы очищаются на success, error и cancellation.
- Кеши subqueries очищаются корнем на первом pull нового statement и остаются стабильными внутри него. Результаты и mutable scratch не разделяются между независимыми statements.
- Scan открывает таблицу по `DatabaseId` из плана через `StorageSet`/`StorageSession` и передаёт физические требования одним `ScanRequest`.
- INSERT добавляет целевую таблицу через `writable`, затем читает источник в исходном snapshot потоково: формирует и проверяет каждую строку перед `append`, не буферизуя весь источник. Движок вызывает finish только после успешного drain.
- Parallel operators сохраняют результат последовательного плана, ограничивают число workers и объединяют partial states без скрытой зависимости от порядка планировщика задач.

## Маршрут изменения

Для нового оператора сначала определи контракт в `PlanNode`, затем добавь блочную реализацию в `ops/` и обе ветки диспетчеризации, если узел участвует в read и DML. Подробные границы блочного пути описаны в `knowledge/adr/0003-block-execution.md`.
