# Результат этапа 1: общий ServerContext, HTTP-пул и однократный parse

## Реализовано

- Общий `ServerContext` создаётся один раз и разделяет каталог, файловое хранилище, реестры, `QueryPlanner`, query defaults и connection registry между HTTP и native TCP сессиями.
- HTTP использует постоянный пул с одной SQL-сессией внутри каждого воркера. Размер ограничен числом доступных ядер и ненулевым `max_running_queries`.
- `reset_for_request` перед каждым заданием очищает database, query settings, temporary tables, access policy, cancellation и остальное statement/query state. Process registries, connection source и spill root сохраняются.
- `parse_request_sql` выполняет trailing validation и передаёт owned `StatementPrefix` в `query_stream_prefix`. SELECT и не-SELECT операторы выполняются без повторного parse. Строковый и публичный parsed API сохраняют собственную проверку multi-statement.
- Добавлены проверки изоляции контекста, reset после ошибок и отмены, повторного использования одного HTTP-воркера и отсутствия переноса request state.

## Проверка

Сборка `./scripts/build.sh` прошла. Повторный benchmark содержит все 15 сценариев на обеих шкалах; все результаты сошлись:

```bash
./benchmarks/run.sh --rows 100000,1000000 --runs 5 \
  --output benchmarks/results/stage-1-after.json

./benchmarks/run.sh \
  --profile benchmarks/results/stage-1-after-profile \
  --rows 1000000 --profile-seconds 10
```

CPU-профили всех семи исходных сценариев записаны успешно. В них отсутствуют `FunctionRegistry::builtins`, `DatabaseDir::open`, `open_with_config` и `spawn_blocking`.

Cargo-тесты добавлены, но не запускались без явного разрешения пользователя. Команды для последующей проверки:

```bash
cargo test -p coordinator-engine
cargo test -p coordinator-cli
cargo test -p coordinator
```

## Сравнение с baseline

Медианы `key_range_aggregate`:

- 100 000 строк: 2,370 → 2,339 мс;
- 1 000 000 строк: 2,458 → 2,523 мс.

Изменение находится в пределах разброса замеров; целевые 1,1–1,5 мс не достигнуты. Поэтому производственный критерий задержки этапа 1 нельзя считать подтверждённым.

Остальные результаты на 1M строк включают:

- `full_scan_aggregate`: 4,974 → 4,356 мс;
- `time_aggregate`: 31,679 → 21,112 мс;
- `large_output`: 467,912 → 445,582 мс;
- `join_aggregate`: 62,346 → 61,471 мс;
- `high_cardinality_group_by`: 777,536 → 749,101 мс.

На 100k строк часть сценариев имеет большой разброс, включая `order_limit`; одной медианой такие изменения нельзя считать устойчивой регрессией или оптимизацией.

## Оставшееся узкое место

Финальный `sample` для `key_range_aggregate` показывает основное время в `BlockFilter::next_block`, `NativeScan::next_block`, чтении гранул, `eval`/`Block::fill_row` и файловых `open`/`pread`. Повторная инициализация server/session state больше не является основным ограничением. Дальнейшее ускорение относится к этапам 2–5 и не включалось в эту задачу.
