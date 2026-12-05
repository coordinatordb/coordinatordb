# Benchmarks: phase 4 (the Memory engine)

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

The harness ran three times per build, alternating the builds; comparison cells use
medians. Other programs were active, with a sampled load average of 8–11. Memory
holds the prepared rows in one block. Its point and range workloads scan that block.

## Memory and MergeColumns workloads

| Workload | Statement | 1k | 10k | 100k | 1M |
|---|---|---:|---:|---:|---:|
| `mc_insert_batches` | 1000-row INSERT batches into MergeColumns | 2.5ms/1754K | 22.4ms/1889K | 283.2ms/7254K | 3554.5ms/33420K |
| `mem_insert_batches` | 1000-row INSERT batches into Memory | 2.4ms/1746K | 21.1ms/2111K | 204.4ms/5778K | 2449.6ms/43299K |
| `mc_insert_select` | `INSERT INTO mc SELECT id, k, v, g FROM t` | 0.8ms/364K | 5.8ms/5809K | 52.9ms/20160K | 536.9ms/167300K |
| `mem_insert_select` | `INSERT INTO mem SELECT id, k, v, g FROM t`, one block | 0.5ms/261K | 4.7ms/5098K | 46.6ms/17994K | 501.5ms/159245K |
| `mc_full_scan` | `SELECT sum(g), count(v) FROM mc` | 0.3ms/325K | 2.6ms/5225K | 27.0ms/13857K | 268.5ms/117392K |
| `mem_full_scan` | `SELECT sum(g), count(v) FROM mem` | 0.3ms/252K | 2.9ms/4784K | 28.4ms/15701K | 300.2ms/148306K |
| `mc_group_by` | `SELECT g, count(*) FROM mc GROUP BY g` | 0.2ms/286K | 1.9ms/4885K | 17.3ms/13258K | 174.8ms/116786K |
| `mem_group_by` | `SELECT g, count(*) FROM mem GROUP BY g` | 0.3ms/254K | 2.5ms/4787K | 26.7ms/15703K | 252.6ms/148309K |
| `mem_key_point` | `SELECT v FROM mem WHERE id = 500` | 0.2ms/249K | 1.5ms/4781K | 15.8ms/15698K | 159.0ms/148303K |
| `mem_key_range` | `SELECT count(*), sum(g) FROM mem WHERE id BETWEEN 400 AND 1400` | 0.3ms/253K | 1.9ms/4786K | 17.4ms/15702K | 180.0ms/148308K |
| `mc_update_10pct` | change non-key values for 10% of rows | 0.9ms/396K | 2.3ms/5782K | 21.8ms/15094K | 221.9ms/123140K |
| `mem_update_10pct` | change non-key values for 10% of rows | 0.2ms/255K | 2.0ms/4827K | 20.4ms/16368K | 206.6ms/153817K |
| `mc_delete_10pct` | remove 10% of rows from MergeColumns | 0.2ms/283K | 1.0ms/4882K | 9.9ms/13255K | 100.6ms/116826K |
| `mem_delete_10pct` | remove 10% of rows from Memory | 0.2ms/249K | 1.8ms/4785K | 18.0ms/15722K | 206.5ms/148440K |
| `mem_delete_half` | remove half of the rows, including the measured compaction | 0.3ms/272K | 2.4ms/5136K | 22.7ms/18856K | 266.4ms/174354K |

## Allocated table data

A counting-allocator sample of 200,000 rows containing an Int64 and a short string
holds 5,181,285 bytes for 5,177,800 bytes of column data. Removing half the rows and
compacting leaves 2,590,548 bytes. DROP TABLE returns live heap to its starting value.
In the workload table, the 1M-row batch build holds about 43 MiB for Memory and
33 MiB for MergeColumns. The measurements include preparation allocations still live
during the statement.

## Comparison sample

These are the recorded three-run medians at 1M rows. The 1M-row peak heaps were equal
to the KiB across the runs. Some smaller cells cross a 1 KiB rounding boundary.
The point and key-range-delete workloads differ by 0.1 ms, the printed resolution.
For update, merge and batch insert, fastest-run comparisons were respectively
206.7/210.5 ms, 187.6/188.0 ms and 3527/3554 ms. The restart check passed for both builds.

| Workload | Before, 1M | After, 1M | Change |
|---|---:|---:|---:|
| `mc_insert_batches` | 3537.6ms/33420K | 3617.3ms/33420K | +2% |
| `mc_full_scan` | 273.4ms/117392K | 268.5ms/117392K | −2% |
| `mc_group_by` | 175.4ms/116786K | 173.4ms/116786K | −1% |
| `mc_key_point` | 1.3ms/117202K | 1.4ms/117202K | +8% |
| `mc_key_range` | 1.5ms/117083K | 1.4ms/117083K | −7% |
| `mc_insert_select` | 536.7ms/167300K | 538.6ms/167300K | 0% |
| `mc_commit_merge` | 190.7ms/140847K | 196.4ms/140847K | +3% |
| `mc_update_10pct` | 207.5ms/123140K | 216.3ms/123140K | +4% |
| `mc_update_key_10pct` | 207.4ms/124754K | 208.5ms/124754K | +1% |
| `mc_delete_10pct` | 96.0ms/116826K | 96.8ms/116826K | +1% |
| `mc_delete_key_range` | 1.3ms/116750K | 1.4ms/116750K | +8% |

## Recorded engine rows

```text
scalability (wall-clock ms / peak heap KiB), sizes [1000, 10000, 100000, 1000000]
workload                              1000             10000            100000           1000000
mc_insert_batches              2.5ms/1754K      22.4ms/1889K     283.2ms/7254K   3554.5ms/33420K
mem_insert_batches             2.4ms/1746K      21.1ms/2111K     204.4ms/5778K   2449.6ms/43299K
mc_full_scan                    0.3ms/325K       2.6ms/5225K     27.0ms/13857K   268.5ms/117392K
mem_full_scan                   0.3ms/252K       2.9ms/4784K     28.4ms/15701K   300.2ms/148306K
mc_group_by                     0.2ms/286K       1.9ms/4885K     17.3ms/13258K   174.8ms/116786K
mem_group_by                    0.3ms/254K       2.5ms/4787K     26.7ms/15703K   252.6ms/148309K
mc_key_point                    0.2ms/324K       1.3ms/5225K      1.5ms/13668K     1.4ms/117202K
mem_key_point                   0.2ms/249K       1.5ms/4781K     15.8ms/15698K   159.0ms/148303K
mc_key_range                    0.3ms/325K       1.2ms/5177K      1.4ms/13550K     1.4ms/117083K
mem_key_range                   0.3ms/253K       1.9ms/4786K     17.4ms/15702K   180.0ms/148308K
mc_insert_select                0.8ms/364K       5.8ms/5809K     52.9ms/20160K   536.9ms/167300K
mc_commit_merge                 0.5ms/578K       2.3ms/6585K     19.4ms/22973K   196.4ms/140847K
mc_update_10pct                 0.9ms/396K       2.3ms/5782K     21.8ms/15094K   221.9ms/123140K
mc_update_key_10pct             0.3ms/397K       2.6ms/5782K     21.5ms/15142K   215.9ms/124754K
mc_delete_10pct                 0.2ms/283K       1.0ms/4882K      9.9ms/13255K   100.6ms/116826K
mc_delete_key_range             0.3ms/287K       1.2ms/4906K      1.5ms/13224K     1.2ms/116750K
mem_insert_select               0.5ms/261K       4.7ms/5098K     46.6ms/17994K   501.5ms/159245K
mem_update_10pct                0.2ms/255K       2.0ms/4827K     20.4ms/16368K   206.6ms/153817K
mem_delete_10pct                0.2ms/249K       1.8ms/4785K     18.0ms/15722K   206.5ms/148440K
mem_delete_half                 0.3ms/272K       2.4ms/5136K     22.7ms/18856K   266.4ms/174354K
restart check: passed
process peak RSS: 0 KiB
```

Process RSS output reads /proc/self/status, unavailable on macOS; its printed zero is not a measured RSS value.
