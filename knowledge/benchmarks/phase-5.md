# Benchmarks: phase 5 (multi-threading)

Recorded MergeColumns and Memory measurements from this benchmark series. Workload
definitions and preparation belong to that series; operation labels describe what was
measured and are not an executable SQL reference. See [engine benchmarks](engines.md)
for current measurements and their full methodology.

## Machine

| | |
|---|---|
| CPU | Apple M2 Pro, 12 cores (8 performance, 4 efficiency) |
| RAM | 16 GiB |
| OS | macOS 13.4.1 (22F770820d) |
| Rust | rustc 1.98.1 (48a229cea 2026-09-01), the `bench` profile (`release` defaults) |

The machine ran other programs throughout: a gateway process at 120–130% of a core, a
browser at up to 130%, and a load average of 4 to 6 before each run (each run adds its
own threads to it). A cell with more threads than the free cores measures the sharing
of them too.

## Method

Each statement cell is wall-clock milliseconds / peak heap KiB on a newly prepared
in-memory dataset of 1k, 10k, 100k or 1M rows. Build rows include their preparation.
Other rows exclude preparation time, but peak heap includes table data and preparation
allocations that remain live. The dataset uses id, k = id % 977, v = 'r' concatenated
with id, and g = id % 10. MergeColumns is ordered by id; Memory has no sorting key.

The machine ran other programs, with sampled load averages of 4–6 before each run.
Parallel-reader cells use 200,000 rows, independent connections and two seconds per
cell. A writer adds rows while readers run, so later cells read larger tables.
Writer rates below are iterations of that series' multi-insert fixture, not the
two-insert steps/s of the current harness.

## Parallel readers

| Shape | Code | 1 | 2 | 4 | 8 | 12 |
|---|---|---:|---:|---:|---:|---:|
| `mc_point` | before | 816 | 1,583 | 2,951 | 4,535 | 4,594 |
| | after | 776 | 1,544 | 2,663 | 3,830 | 4,114 |
| `mc_point+writer` | before | 630 | 1,179 | 2,398 | 3,392 | 4,020 |
| | after | 803 | 1,525 | 2,750 | 3,842 | 4,083 |
| `mem_point` | before | 36 | 69 | 128 | 210 | 260 |
| | after | 44 | 83 | 147 | 229 | 235 |
| `mem_point+writer` | before | 32 | 64 | 126 | 223 | 253 |
| | after | 43 | 85 | 147 | 226 | 244 |
| `mc_scan` | before | 52 | 102 | 201 | 363 | 409 |
| | after | 63 | 126 | 242 | 373 | 402 |
| `mc_scan+writer` | before | 45 | 91 | 191 | 295 | 343 |
| | after | 63 | 124 | 238 | 363 | 395 |
| `mem_scan` | before | 32 | 63 | 121 | 201 | 231 |
| | after | 41 | 80 | 147 | 214 | 241 |
| `mem_scan+writer` | before | 30 | 60 | 115 | 199 | 221 |
| | after | 39 | 77 | 141 | 205 | 225 |

The recorded writer rate is 15.5–15.9 iterations/s for the second build and
15.2–17.3 for the comparison build. MergeColumns point reads decode a granule and
reach 5.3 times their one-reader throughput at 12 readers. Additional alternating
eight-reader samples measured 4254, 3542 and 3941 queries/s against 4273, 3184 and 3923.
Six single-reader samples per build ranged from 699 to 809 queries/s, with medians
781 and 801. Merges on the maintenance pool allow the recorded MergeColumns
reader-plus-writer cells to remain within 0–3% of reader-only throughput.

A 200,000-row scan has two morsels at 163,840 rows per morsel; the second holds 18%
of the input. Multiple readers also compete for those execution threads.

## One query on many threads

These cells use 1M rows, max_threads 1, 2, 4, 8 and 12, and the median of five queries.

| Query | Statement | 1 | 2 | 4 | 8 | 12 |
|---|---|---:|---:|---:|---:|---:|
| `mc_full_scan` | `SELECT sum(g), count(v) FROM mc` | 246.2 | 131.5 | 94.2 | 63.7 | 63.7 |
| `mc_filter` | `SELECT count(), sum(g) FROM mc WHERE k < 100` | 93.2 | 47.8 | 31.6 | 16.9 | 16.6 |
| `mc_group_by` | `SELECT k, count(), sum(id) FROM mc GROUP BY k` | 245.3 | 125.3 | 83.8 | 44.2 | 45.9 |
| `mc_rows` | `SELECT id, v FROM mc WHERE k = 5` | 146.4 | 75.2 | 48.1 | 31.6 | 29.3 |
| `mc_top_10` | `SELECT id, v FROM mc ORDER BY v DESC LIMIT 10` | 322.1 | 194.9 | 137.5 | 96.7 | 99.3 |
| `mem_full_scan` | `SELECT sum(g), count(v) FROM mem` | 266.0 | 140.1 | 101.6 | 69.3 | 71.2 |
| `mem_group_by` | `SELECT k, count(), sum(id) FROM mem GROUP BY k` | 304.6 | 164.0 | 107.9 | 72.8 | 71.2 |
| `mem_top_10` | `SELECT id, v FROM mem ORDER BY v DESC LIMIT 10` | 329.7 | 205.2 | 137.8 | 80.0 | 79.3 |

## Speedup over one thread

| Query | 2 | 4 | 8 | 12 |
|---|---:|---:|---:|---:|
| `mc_full_scan` | 1.9 | 2.6 | 3.9 | 3.9 |
| `mc_filter` | 1.9 | 2.9 | 5.5 | 5.6 |
| `mc_group_by` | 2.0 | 2.9 | 5.5 | 5.3 |
| `mc_rows` | 1.9 | 3.0 | 4.6 | 5.0 |
| `mc_top_10` | 1.7 | 2.3 | 3.3 | 3.2 |
| `mem_full_scan` | 1.9 | 2.6 | 3.8 | 3.7 |
| `mem_group_by` | 1.9 | 2.8 | 4.2 | 4.3 |
| `mem_top_10` | 1.6 | 2.4 | 4.1 | 4.2 |

## Statement comparison

The following table compares three-run medians at 1M rows. The build with pool
maintenance measures a background merge from SYSTEM START MERGES until publication;
the other build measures a merge during a write. These are different timing boundaries.

| Workload | Before, 1M | After, 1M | Change |
|---|---:|---:|---:|
| `mc_insert_batches` | 3348.7ms/33425K | 2106.9ms/26104–26190K | −37% |
| `mem_insert_batches` | 2049.5ms/43304K | 1987.6ms/43306K | −3% |
| `mc_full_scan` | 261.5ms/117397K | 65.6ms/121673–121675K | −75% |
| `mem_full_scan` | 281.0ms/148311K | 67.1ms/148328K | −76% |
| `mc_group_by` | 171.4ms/116791K | 33.0ms/118753–118764K | −81% |
| `mem_group_by` | 251.6ms/148314K | 57.4ms/148348K | −77% |
| `mc_key_point` | 1.3ms/117207K | 1.4ms/117211K | +8% |
| `mem_key_point` | 152.8ms/148309K | 38.7ms/148319K | −75% |
| `mc_key_range` | 1.6ms/117089K | 1.3ms/117093K | −19% |
| `mem_key_range` | 172.1ms/148313K | 36.4ms/148325K | −79% |
| `mc_insert_select` | 528.3ms/167305K | 510.1ms/167309K | −3% |
| `mc_background_merge` | 183.8ms/140853K | 185.6ms/140862K | +1% |
| `mc_update_10pct` | 205.9ms/123145K | 202.4ms/123149K | −2% |
| `mc_update_key_10pct` | 207.2ms/124760K | 203.9ms/124764K | −2% |
| `mc_delete_10pct` | 97.4ms/116832K | 94.8ms/116836K | −3% |
| `mc_delete_key_range` | 1.2ms/116756K | 1.3ms/116760K | +8% |
| `mem_insert_select` | 471.6ms/159251K | 448.1ms/159255K | −5% |
| `mem_update_10pct` | 199.2ms/153824K | 195.7ms/153828K | −2% |
| `mem_delete_10pct` | 170.3ms/148446K | 167.0ms/148450K | −2% |
| `mem_delete_half` | 218.4ms/174360K | 186.3ms/148458K | −15% |

Parallel scans at 1M rows split into morsels; 100k rows fit in one morsel.
The recorded 1M-row improvements are 4.0 times for MergeColumns full scan, 5.2 for
its grouping, 4.2 for Memory full scan, 4.4 for its grouping and 3.9–4.7 for Memory
key scans. Worker-local decoded columns add 4.2 MiB to the MergeColumns full-scan peak
and 1.9 MiB to its grouping peak.

MergeColumns batch inserts are 37% faster in this sample while merges run on the
pool. At 10k and 100k rows, overlapping merge buffers add 1.1–1.3 MiB. At 1M rows,
the peak is 7.1 MiB lower and occurs at row 621,000 rather than 841,000; the largest
final part holds 588,000 rather than 837,000 rows. Compaction after deleting half a
Memory block lowers the timed statement by 15% and its peak heap by 25.3 MiB.

Process-level pool state adds 4–6 KiB to later cells. Parallel Memory scans add
10–34 KiB of cursor and partial state, and background merge adds 9 KiB of task state.
The restart check passed for both builds.

## Recorded engine rows

### Sample 1

```text
parallel readers: queries/s of all readers (200000 rows, 2 s per cell)
shape                              1           2           4           8          12 writer iterations/s
mc_point                         776        1544        2663        3830        4114
mc_point+writer                  803        1525        2750        3842        4083        15.9
mem_point                         44          83         147         229         235
mem_point+writer                  43          85         147         226         244        15.7
mc_scan                           63         126         242         373         402
mc_scan+writer                    63         124         238         363         395        15.5
mem_scan                          41          80         147         214         241
mem_scan+writer                   39          77         141         205         225        15.6
one query on many threads: ms per statement by max_threads (1000000 rows, median of 5)
query                              1           2           4           8          12
mc_full_scan                   246.2       131.5        94.2        63.7        63.7
mc_filter                       93.2        47.8        31.6        16.9        16.6
mc_group_by                    245.3       125.3        83.8        44.2        45.9
mc_rows                        146.4        75.2        48.1        31.6        29.3
mc_top_10                      322.1       194.9       137.5        96.7        99.3
mem_full_scan                  266.0       140.1       101.6        69.3        71.2
mem_group_by                   304.6       164.0       107.9        72.8        71.2
mem_top_10                     329.7       205.2       137.8        80.0        79.3
```

### Sample 2

```text
parallel readers: queries/s of all readers (200000 rows, 2 s per cell)
shape                              1           2           4           8          12 writer iterations/s
mc_point                         816        1583        2951        4535        4594
mc_point+writer                  630        1179        2398        3392        4020        15.2
mem_point                         36          69         128         210         260
mem_point+writer                  32          64         126         223         253        16.5
mc_scan                           52         102         201         363         409
mc_scan+writer                    45          91         191         295         343        15.8
mem_scan                          32          63         121         201         231
mem_scan+writer                   30          60         115         199         221        16.4
```

### Sample 3

```text
scalability (wall-clock ms / peak heap KiB), sizes [1000, 10000, 100000, 1000000]
workload                              1000             10000            100000           1000000
mc_insert_batches              2.3ms/1759K      20.2ms/3169K     206.4ms/8496K   2131.2ms/26155K
mem_insert_batches             1.9ms/1755K      19.0ms/2118K     198.3ms/5785K   1975.3ms/43306K
mc_full_scan                    0.3ms/334K       2.6ms/5234K     26.2ms/13866K    73.8ms/121673K
mem_full_scan                   0.3ms/262K       2.8ms/4794K     28.3ms/15710K    67.1ms/148328K
mc_group_by                     0.2ms/295K       2.0ms/4894K     17.8ms/13267K    33.0ms/118764K
mem_group_by                    0.3ms/264K       2.6ms/4797K     25.1ms/15713K    51.9ms/148348K
mc_key_point                    0.2ms/334K       1.2ms/5235K      1.3ms/13678K     1.4ms/117211K
mem_key_point                   0.2ms/259K       1.5ms/4792K     15.0ms/15708K    34.1ms/148319K
mc_key_range                    0.2ms/335K       1.2ms/5187K      1.3ms/13560K     1.5ms/117093K
mem_key_range                   0.3ms/264K       1.9ms/4797K     16.8ms/15713K    34.2ms/148325K
mc_insert_select                0.6ms/374K       4.9ms/5818K     51.5ms/20170K   502.3ms/167309K
mc_background_merge             0.5ms/587K       2.3ms/6600K     20.5ms/22988K   183.0ms/140862K
mc_update_10pct                 0.3ms/406K       2.3ms/5791K     20.6ms/15103K   201.5ms/123149K
mc_update_key_10pct             0.3ms/407K       2.2ms/5792K     20.3ms/15152K   204.7ms/124764K
mc_delete_10pct                 0.2ms/293K       1.0ms/4892K      9.2ms/13265K    94.8ms/116836K
mc_delete_key_range             0.2ms/297K       1.2ms/4915K      1.2ms/13234K     1.3ms/116760K
mem_insert_select               0.5ms/272K       4.2ms/5108K     40.3ms/18004K   448.1ms/159255K
mem_update_10pct                0.2ms/265K       1.9ms/4838K     18.2ms/16378K   195.7ms/153828K
mem_delete_10pct                0.2ms/260K       1.6ms/4795K     16.4ms/15732K   168.0ms/148450K
mem_delete_half                 0.2ms/261K       1.8ms/4816K     17.8ms/15740K   185.0ms/148458K
restart check: passed
process peak RSS: 0 KiB
```

Process RSS output reads /proc/self/status, unavailable on macOS; its printed zero is not a measured RSS value.
