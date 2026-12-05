# Benchmarks: phase 3 (DELETE and UPDATE)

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

This series records one run per cell, with a second run used to check outliers.
Other programs occupied the machine, including a process using 50–110% of one core.
Each timed write is the first change of a prepared table.

## MergeColumns write workloads

| Workload | Statement | 1k | 10k | 100k | 1M |
|---|---|---:|---:|---:|---:|
| `mc_update_10pct` | change non-key values for 10% of rows | 0.3ms/396K | 2.2ms/5782K | 20.6ms/15094K | 202.8ms/123140K |
| `mc_update_key_10pct` | change sorting-key values for 10% of rows | 0.3ms/397K | 2.2ms/5782K | 20.4ms/15142K | 205.8ms/124754K |
| `mc_delete_10pct` | remove 10% of rows from MergeColumns | 0.2ms/283K | 1.0ms/4882K | 9.4ms/13255K | 95.4ms/116826K |
| `mc_delete_key_range` | `DELETE FROM mc WHERE id BETWEEN 400 AND 1400` | 0.2ms/287K | 1.2ms/4905K | 1.2ms/13224K | 1.2ms/116750K |

## Additional live heap

Counting-allocator measurements exclude memory already live at statement start.
Increasing rows fourfold adds 6% to the delete peak and 3% to the update peak.
The merge measurements are 1.9 KB above the comparison series at both sizes.

| Peak heap above the start | 20k rows | 80k rows |
|---|---:|---:|
| `INSERT INTO m SELECT * FROM src`, 5000 rows a part | 444191 B | 449061 B |
| `OPTIMIZE TABLE g FINAL` over four parts, 1000 rows a granule | 395556 B | 445473 B |
| `DELETE FROM g WHERE k >= 1` after the merge, its one part | 75838 B | 80542 B |
| change every string value in m, 5000 rows a part | 973149 B | 998548 B |

## Comparison sample

The following measurements retain the two recorded builds at 1M rows. The scan and
statement mask state accounts for about 1 KiB of additional live heap. The key-point
workload measured 3.1 ms once and 1.3 ms in the second run; differences of 0.1 ms are
at the printed resolution. The restart check passed for both builds.

| Workload | Before, 1M | After, 1M | Change |
|---|---:|---:|---:|
| `mc_insert_batches` | 3416.1ms/33419K | 3442.0ms/33420K | +1% |
| `mc_full_scan` | 289.7ms/117391K | 263.5ms/117392K | −9% |
| `mc_group_by` | 174.6ms/116785K | 169.8ms/116786K | −3% |
| `mc_key_point` | 1.3ms/117201K | 3.1ms/117202K (second run 1.3ms) | 0% |
| `mc_key_range` | 1.4ms/117083K | 1.5ms/117083K | +7% |
| `mc_insert_select` | 502.0ms/167299K | 503.0ms/167300K | 0% |
| `mc_commit_merge` | 185.8ms/140846K | 187.9ms/140847K | +1% |

## Recorded engine rows

```text
scalability (wall-clock ms / peak heap KiB), sizes [1000, 10000, 100000, 1000000]
workload                              1000             10000            100000           1000000
mc_insert_batches              2.5ms/1754K      20.3ms/1889K     272.1ms/7254K   3442.0ms/33420K
mc_full_scan                    0.3ms/325K       2.6ms/5225K     25.9ms/13857K   263.5ms/117392K
mc_group_by                     0.2ms/286K       1.9ms/4885K     17.7ms/13258K   169.8ms/116786K
mc_key_point                    0.2ms/324K       1.2ms/5225K      1.3ms/13668K     3.1ms/117202K
mc_key_range                    0.3ms/325K       1.5ms/5177K      1.6ms/13550K     1.5ms/117083K
mc_insert_select                0.6ms/364K       4.9ms/5809K     49.9ms/20160K   503.0ms/167300K
mc_commit_merge                 0.5ms/578K       2.2ms/6585K     20.4ms/22973K   187.9ms/140847K
mc_update_10pct                 0.3ms/396K       2.2ms/5782K     20.6ms/15094K   202.8ms/123140K
mc_update_key_10pct             0.3ms/397K       2.2ms/5782K     20.4ms/15142K   205.8ms/124754K
mc_delete_10pct                 0.2ms/283K       1.0ms/4882K      9.4ms/13255K    95.4ms/116826K
mc_delete_key_range             0.2ms/287K       1.2ms/4905K      1.2ms/13224K     1.2ms/116750K
restart check: passed
process peak RSS: 0 KiB
```

Process RSS output reads /proc/self/status, unavailable on macOS; its printed zero is not a measured RSS value.
