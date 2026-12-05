# Benchmarks: phase 2 (MergeColumns MVP)

Recorded MergeColumns and Memory measurements from this benchmark series. Workload
definitions and preparation belong to that series; operation labels describe what was
measured and are not an executable SQL reference. See [engine benchmarks](engines.md)
for current measurements and their full methodology.

## Machine

| | |
|---|---|
| CPU | Apple M2 Pro, 12 cores |
| RAM | 16 GiB |
| OS | macOS 13.4.1 (22F770820d) |
| Rust | rustc 1.98.1 (48a229cea 2026-09-01), the `bench` profile (`release` defaults) |

## Method

Each statement cell is wall-clock milliseconds / peak heap KiB on a newly prepared
in-memory dataset of 1k, 10k, 100k or 1M rows. Build rows include their preparation.
Other rows exclude preparation time, but peak heap includes table data and preparation
allocations that remain live. The dataset uses id, k = id % 977, v = 'r' concatenated
with id, and g = id % 10. MergeColumns is ordered by id; Memory has no sorting key.

This series records one run per cell. Independent four-run samples at 1M rows
measured the MergeColumns scan at 256–262 ms and grouping at 166–180 ms. The primary
index selects granules of 8192 rows, so the key workloads decode a granule rather than
a single row. The timed merge combines ten large parts after an additional one-row
insert. INSERT SELECT streams its source into parts of at most 1048449 rows.

## MergeColumns workloads

| Workload | Statement | 1k | 10k | 100k | 1M |
|---|---|---:|---:|---:|---:|
| `mc_full_scan` | `SELECT sum(g), count(v) FROM mc` | 0.3ms/324K | 2.8ms/5224K | 28.3ms/13856K | 274.3ms/117391K |
| `mc_group_by` | `SELECT g, count(*) FROM mc GROUP BY g` | 0.2ms/285K | 1.8ms/4884K | 17.1ms/13257K | 180.1ms/116785K |
| `mc_key_point` | `SELECT v FROM mc WHERE id = 500` | 0.2ms/323K | 1.2ms/5224K | 1.3ms/13668K | 1.4ms/117201K |
| `mc_key_range` | `SELECT count(*), sum(g) FROM mc WHERE id BETWEEN 400 AND 1400` | 0.2ms/324K | 1.1ms/5176K | 1.2ms/13549K | 1.2ms/117083K |
| `mc_insert_batches` | 1000-row INSERT batches into MergeColumns | 2.3ms/1754K | 19.9ms/1888K | 258.2ms/7252K | 3246.7ms/33419K |
| `mc_insert_select` | `INSERT INTO mc SELECT id, k, v, g FROM t` | 0.6ms/364K | 4.8ms/5808K | 48.0ms/20160K | 483.5ms/167299K |
| `mc_commit_merge` | a one-row `INSERT` whose commit merges | 0.5ms/577K | 2.1ms/6584K | 19.4ms/22972K | 176.7ms/140846K |

## Additional live heap

These counting-allocator measurements exclude memory already live at statement start.
Increasing input from 20k to 80k rows adds 1% to the insert peak and 13% to the merge peak.

| Peak heap above the start | 20k rows | 80k rows |
|---|---:|---:|
| `INSERT INTO m SELECT * FROM src`, 5000 rows a part | 444191 B | 449061 B |
| `OPTIMIZE TABLE g FINAL` over four parts, 1000 rows a granule | 393660 B | 443577 B |

## Recorded engine rows

```text
scalability (wall-clock ms / peak heap KiB), sizes [1000, 10000, 100000, 1000000]
workload                              1000             10000            100000           1000000
mc_insert_batches              2.3ms/1754K      19.9ms/1888K     258.2ms/7252K   3246.7ms/33419K
mc_full_scan                    0.3ms/324K       2.8ms/5224K     28.3ms/13856K   274.3ms/117391K
mc_group_by                     0.2ms/285K       1.8ms/4884K     17.1ms/13257K   180.1ms/116785K
mc_key_point                    0.2ms/323K       1.2ms/5224K      1.3ms/13668K     1.4ms/117201K
mc_key_range                    0.2ms/324K       1.1ms/5176K      1.2ms/13549K     1.2ms/117083K
mc_insert_select                0.6ms/364K       4.8ms/5808K     48.0ms/20160K   483.5ms/167299K
mc_commit_merge                 0.5ms/577K       2.1ms/6584K     19.4ms/22972K   176.7ms/140846K
restart check: passed
process peak RSS: 0 KiB
```

Process RSS output reads /proc/self/status, unavailable on macOS; its printed zero is not a measured RSS value.
