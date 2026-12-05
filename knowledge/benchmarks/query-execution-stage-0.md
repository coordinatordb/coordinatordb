# Точка отсчёта для этапов 0–1 ускорения запросов

## Состояние дерева

- HEAD: `5f326da9dcb8b390a4dbd9dbdef946347e8098c4` (`Fixes 20`).
- Рабочее дерево было изменённым: в него входили текущий блочный путь, расширение benchmark-suite и первая часть общего `ServerContext`. Поэтому этот отчёт фиксирует именно состояние перед постоянным HTTP-пулом, сбросом сессии и удалением повторного trailing-parse, а не чистый HEAD.
- Система: macOS, Apple M2 Pro, `arm64`.
- Rust: `rustc 1.98.1 (48a229cea 2026-09-01) (Homebrew)`.
- Новые коммиты, merge и другие операции с историей не выполнялись.

## Контрольный набор

К семи исходным сценариям добавлены:

- `wide_projection`: таблица из 20 колонок, фильтрация и проекция;
- `high_cardinality_group_by`: 100 000 и 1 000 000 групп со скалярным результатом;
- `expression_filter` и `expression_project`: выражения в `WHERE` и `SELECT`;
- `left_join`;
- `view_filter` и `derived_table`;
- `large_output`: упорядоченная выдача 100 000 строк.

Детерминированный набор `wide_events` создаётся и загружается обоими benchmark-адаптерами. Режим `--profile` отдельно повторяет семь исходных сценариев на изолированном release-сервере и записывает macOS `sample` без мониторинга памяти.

## Команды

```bash
./benchmarks/run.sh --rows 100000,1000000 --runs 5 \
  --output benchmarks/results/stage-0-before.json

./benchmarks/run.sh \
  --profile benchmarks/results/stage-0-before-profile \
  --rows 1000000 --profile-seconds 10
```

Встроенные исходные результаты `workloads` и `concurrency` также сохранены в `benchmarks/results/stage0-harness/`. Дополнительные прежние серии находятся в `target/phase6-baseline/` и `target/phase6-after/`.

## Результаты

- `benchmarks/results/stage-0-before.json`: все 15 сценариев завершились со статусом `OK` на 100 000 и 1 000 000 строк, результаты адаптеров совпали.
- `benchmarks/results/stage-0-before-profile/manifest.json`: присутствуют все семь исходных сценариев, по каждому записан непустой профиль в `cpu/*.sample.txt.gz`.
- `key_range_aggregate`: медиана 2,37 мс на 100 000 строк и 2,46 мс на 1 000 000 строк.
- `full_scan_aggregate`: 3,41 мс и 4,97 мс соответственно.
- `large_output`: 69,49 мс и 467,91 мс соответственно.

Сборка завершилась успешно. Предупреждения компоновщика касались только разницы целевых версий macOS у системных Rust-библиотек и проекта. Cargo-тесты не запускались.
