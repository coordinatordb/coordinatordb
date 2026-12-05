# Проверка этапов 4–5 ускорения запросов

## Среда и команды

Проверка выполнена на macOS aarch64. Полный бинарник собран через `./scripts/build.sh`. Итоговый отчёт: `benchmarks/results/stage-5-final.json`.

```bash
./benchmarks/run.sh --rows 100000,1000000 --runs 5 \
  --output benchmarks/results/stage-5-final.json
```

Все сценарии обеих СУБД завершились успешно, benchmark equivalence подтверждено. Более ранние контрольные отчёты сохранены в `stage-5-after.json` и `stage-5-reviewed.json`.

## Медианы CoordinatorDB

| Сценарий | 100k, мс | 1M, мс |
|---|---:|---:|
| full_scan_aggregate | 3.86 | 5.90 |
| filter | 5.11 | 8.44 |
| group_by | 8.73 | 15.48 |
| join_aggregate | 7.09 | 56.64 |
| time_aggregate | 5.30 | 16.65 |
| high_cardinality_group_by | 74.30 | 816.68 |
| multi_key_group_by | 51.79 | 126.49 |
| left_join | 12.94 | 148.32 |
| derived_table | 5.17 | 41.32 |

`join_aggregate` на 1M укладывается в критерий единиц–десятков миллисекунд. Промежуточные варианты merge показали регрессию до 2.34 с из-за 256-кратного хеширования и полных проходов по partial groups; итоговая реализация использует сохранённые `StoredGroupKey` и списки group id по долям без повторного canonical encoding. High-cardinality в итоговом прогоне — 816.68 мс и 217.44 MiB, то есть производительность этого сценария остаётся ограничением, а не достигнутым ускорением относительно 759.59 мс в `stage-5-reviewed.json`.

`multi_key_group_by` на 1M улучшился с 773.25 до 126.49 мс. Остальные сценарии сравниваются по полному JSON, поскольку фоновая нагрузка и параллельные изменения output path между прогонами менялись.

## Реализованные пути

- Parallel GROUP BY использует плотные `GroupAggregate`, прямой merge без сериализации и 256 независимых долей. External aggregation читает независимые spill-партиции в те же плотные состояния.
- Hash join поддерживает INNER/LEFT/RIGHT/FULL/SEMI/ANTI, runtime min/max отсев integer probe keys и projection только нужных агрегату регистров.
- PREWHERE пропускает remaining columns пустых гранул и компактирует частично подошедшие сразу после чтения с учётом delete mask и row candidates.
- Morsels одного запроса разделяют read-only descriptors. PartCache разделён на 32 LRU-шарда; `uncompressed_cache_bytes` включает отдельный 32-шардовый LRU разжатых блоков.
- LowCardinality comparisons работают на уникальных dictionary keys или парах кодов, без логического `Value` на каждую строку.
- Колоночные CODEC-цепочки поддерживают Delta, DoubleDelta, Gorilla и T64 перед блочным сжатием.

## Ручные сценарии

На временной базе и повторном запуске с `uncompressed_cache_bytes=256M` проверены:

- 100 000 групп при `max_workers=4`: 100 000 строк и сумма 4 999 950 000;
- external aggregation при `max_group_by_memory=1024`: тот же результат;
- SEMI/ANTI, включая LEFT ANTI с Nullable-схемой и случай unmatched строк перед последней matched;
- duplicate build keys, INNER/LEFT/RIGHT/FULL JOIN и JOIN→Aggregate;
- LowCardinality filter, grouping и self-join по dictionary key;
- частичный PREWHERE и PREWHERE после удаления половины строк: 4 450 строк, сумма 20 243 050;
- повторные запросы с включённым uncompressed-block cache;
- Nullable codecs, BFloat16 и все четыре transform-кодека.

Повторное ревью дополнительно исправило append dictionary granules, register rebasing PREWHERE на правой JOIN-стороне, nullable block cuts, учёт роста dense states и flush unmatched RIGHT/ANTI-строк.

## Неподтверждённые критерии

- Автоматические тесты не запускались без отдельного разрешения пользователя. Для полной проверки требуется `cargo test --workspace`.
- Число `open()`/`pread()` напрямую не профилировалось, поэтому порядковое сокращение syscalls не заявляется. Реализация shared descriptors, read-ahead и cache проверена сборкой и повторными SQL-запросами, но не syscall-профилем.
- Generic aggregate и редкие scalar fallback могут материализовать `Value`; плотные состояния и dictionary-коды покрывают специализированные горячие пути, не все типы и функции.
- High-cardinality GROUP BY остаётся медленнее прежнего контрольного прогона: 816.68 мс против 759.59 мс. Функциональный двухуровневый merge реализован, но дальнейшее снижение аллокаций и памяти остаётся отдельной оптимизацией.
