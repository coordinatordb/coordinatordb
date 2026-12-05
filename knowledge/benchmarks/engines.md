# Engine benchmarks

Measurements of MergeColumns and Memory using the CoordinatorDB benchmark harnesses:

- [workloads.rs](../../crates/coordinator/benches/workloads.rs): one statement at a time
  on a newly prepared in-memory dataset of 1k, 10k, 100k or 1M rows, with peak heap;
- [concurrency.rs](../../crates/coordinator/benches/concurrency.rs): reader throughput
  across independent connections and one query at `max_workers` 1 through 12.

## Machine

| | |
|---|---|
| CPU | Apple M2 Pro, 12 cores (8 performance, 4 efficiency) |
| RAM | 16 GiB |
| OS | macOS 13.4.1 (22F770820d) |
| Rust | rustc 1.98.1 (48a229cea 2026-09-01), the `bench` profile (`release` defaults) |

## Method and measurement sets

Measured on 2026-11-02 on the machine and compiler listed above. The two
release executables ran three times, alternating, under `/usr/bin/time -l`. All 312
workload cells completed, the restart check passed in each workload run, and all three
concurrency runs completed. No project builds, tests or ClickHouse probes ran alongside
the measurements. Other desktop programs remained open; the one-minute load samples
before and after the six processes ranged from 7.0 to 17.9.

The five INSERT rows were measured again on a subsequent build after an INSERT-only
bookkeeping adjustment, in three fresh processes with
`COORDINATOR_BENCH_FILTER=insert`, on the rebuilt final executable. Their 60 cells replace
the corresponding entries below. Three further fresh processes used
`COORDINATOR_BENCH_FILTER=mc_full_scan` to investigate the full-scan timing separately.
All 72 filtered cells and all six additional restart checks passed. These processes ran
serially without a project build or test beside them; their before/after load samples
ranged from 7.3 to 13.8.

The harness compares MergeColumns and Memory: 27 workload rows and eight
parallel-reader rows. The seed is a Memory table, removed after copying into the table being
read; INSERT SELECT retains it during its measured statement. MergeColumns updates wait
for publication; its deletes use the lightweight mask. Memory updates and deletes use
synchronous CHANGE TABLE mutations. Equijoins, non-key filters and correlated subqueries
run on both engines.

### Peak memory of a process

These measurements belong to the six complete harness processes, before the INSERT-only
bookkeeping adjustment. The later filtered processes measure different workload sets;
they are not substituted into the process RSS or elapsed-time figures.

| Harness | Peak resident memory, median | Range | Wall-clock time, median | Range |
|---|---:|---:|---:|---:|
| `workloads.rs` | 325.5 MiB | 271.5–380.2 MiB | 168.53 s | 168.34–239.76 s |
| `concurrency.rs` | 184.8 MiB | 175.9–195.0 MiB | 135.68 s | 134.59–140.81 s |

Peak heap includes table storage and preparation allocations that remain live during
the statement. It is not an operator-only memory measurement.

### One statement at a time

Each cell is the median milliseconds and the range of peak heap KiB across three runs.
A single heap value means all three runs agreed. INSERT cells come from the final
filtered runs; all other cells retain their complete-matrix measurements.

The [ClickHouse benchmark utility](https://clickhouse.com/docs/concepts/features/tools-and-utilities/clickhouse-benchmark)
reports repeated queries, concurrency and latency distributions separately.
Here `workloads.rs` measures one statement on each newly built dataset, whereas
the one-query section of `concurrency.rs` repeats it five times on a dataset.
Those are different cache conditions. An in-memory dataset is not a cold-filesystem
benchmark, and the two sections cannot establish a cache-related cause for a slowdown.

| Workload | 1,000 | 10,000 | 100,000 | 1,000,000 |
|---|---:|---:|---:|---:|
| `mc_insert_low_cardinality` | 1.7ms/1208K | 12.7ms/1721–1792K | 123.5ms/4150–4707K | 1283.2ms/14451–17472K |
| `mc_insert_batches` | 2.1ms/1630–1631K | 19.7ms/2870–2926K | 202.7ms/6953–7657K | 2038.1ms/23884–25915K |
| `mem_insert_batches` | 2.0ms/1633–1634K | 18.5ms/1999K | 189.5ms/5701K | 1902.8ms/43565K |
| `mc_full_scan` | 0.3ms/198K | 3.0ms/917K | 27.2ms/2236K | 86.3ms/14346–14395K |
| `mem_full_scan` | 0.3ms/129K | 2.4ms/480K | 23.9ms/4084K | 56.1ms/41010K |
| `mc_group_by` | 0.2ms/156K | 1.8ms/574K | 17.5ms/1634K | 36.4ms/11426–11522K |
| `mem_group_by` | 0.2ms/130K | 2.0ms/482K | 17.6ms/4085K | 39.9ms/41024K |
| `mc_key_point` | 0.2ms/196K | 1.3ms/916K | 1.4ms/2046K | 1.8ms/9888K |
| `mem_key_point` | 0.1ms/126K | 1.2ms/478K | 12.4ms/4082K | 30.7ms/41003K |
| `mc_key_range` | 0.2ms/196K | 1.1ms/867K | 1.2ms/1928K | 1.4ms/9769K |
| `mem_key_range` | 0.2ms/131K | 1.1ms/482K | 10.2ms/4086K | 23.2ms/41008K |
| `mc_filter` | 0.2ms/161K | 1.1ms/580K | 11.4ms/1640K | 20.7ms/11441–11450K |
| `mem_filter` | 0.1ms/129K | 1.0ms/481K | 9.7ms/4084K | 17.2ms/41009K |
| `mc_equi_join` | 0.5ms/447K | 2.9ms/2084K | 28.5ms/15625K | 322.1ms/143203K |
| `mem_equi_join` | 0.4ms/465K | 3.1ms/2205K | 26.9ms/18492K | 303.3ms/175155K |
| `mc_correlated_subquery` | 1.9ms/277K | 16.6ms/1395K | 172.7ms/2621K | 1615.1ms/18692K |
| `mem_correlated_subquery` | 1.6ms/138K | 16.1ms/490K | 166.5ms/4093K | 1622.6ms/45333K |
| `mc_insert_select` | 0.5ms/233K | 4.2ms/1779K | 44.4ms/12634K | 595.0ms/101943K |
| `mc_background_merge` | 0.6ms/441–452K | 2.3ms/2195–2199K | 19.2ms/11387–11409K | 184.7ms/33591K |
| `mc_update_10pct` | 0.4ms/229K | 2.5ms/1143–1144K | 18.1ms/3499K | 171.8ms/16373–16374K |
| `mc_delete_10pct` | 0.2ms/161–163K | 1.0ms/580–582K | 8.1ms/1641–1643K | 76.6ms/9788–9790K |
| `mc_delete_key_range` | 0.3ms/166–168K | 1.0ms/604–606K | 1.0ms/1610–1612K | 1.1ms/9443–9445K |
| `mem_insert_select` | 0.4ms/174K | 3.8ms/1191K | 38.4ms/10473K | 590.0ms/93895K |
| `mem_update_10pct` | 0.1ms/152K | 0.8ms/764–765K | 7.3ms/7029K | 73.9ms/66297K |
| `mem_delete_10pct` | 0.1ms/130K | 0.4ms/484K | 4.0ms/4109K | 40.7ms/41135K |
| `mem_delete_half` | 0.1ms/131K | 0.5ms/505K | 4.2ms/4117K | 42.2ms/41143K |

The following MergeColumns and Memory reference sample was measured on the same machine
at commit 647626f. It uses the recorded harness and preparation policy of that build;
heap baselines and surrounding process work can differ. These wall-clock observations
do not attribute changes to a particular implementation change.

| Workload | Reference median, ms | Measured median, ms | Change |
|---|---:|---:|---:|
| `mc_insert_batches` | 2188.4 | 2038.1 | -6.9% |
| `mem_insert_batches` | 2055.8 | 1902.8 | -7.4% |
| `mc_full_scan` | 68.0 | 86.3 | +26.9% |
| `mem_full_scan` | 72.0 | 56.1 | -22.1% |
| `mc_group_by` | 35.6 | 36.4 | +2.2% |
| `mem_group_by` | 54.7 | 39.9 | -27.1% |
| `mc_key_point` | 1.4 | 1.8 | +28.6% |
| `mem_key_point` | 38.1 | 30.7 | -19.4% |
| `mc_key_range` | 1.3 | 1.4 | +7.7% |
| `mem_key_range` | 39.0 | 23.2 | -40.5% |
| `mc_background_merge` | 186.9 | 184.7 | -1.2% |

The complete-matrix MergeColumns full-scan samples are
84.8–121.7 ms, with a median of 86.3 ms. The range-query
samples are 1.2–57.8 ms: the 57.8 ms first-run outlier did not repeat,
and the median is 1.4 ms. The separate full-scan diagnostic on the final
binary measures 69.3 ms, range 65.1–70.3 ms, at 1M rows.
The focused sample does not reproduce the full matrix's increase over the reference.
This diagnostic leaves the main table unchanged. Review found no confirmed new per-row
work in that MergeColumns scan; these samples do not establish a cause for its timing
difference. Desktop load, ALIAS evaluation and column projection are not assigned a
causal share without an isolated comparison.

Mutation measurements use synchronous CHANGE TABLE updates, lightweight deletes on
MergeColumns, and synchronous CHANGE TABLE deletes on Memory. INSERT SELECT includes
streaming its Memory source into the destination table.

### Parallel readers

These rows retain the complete-process results from before the INSERT-only bookkeeping
adjustment, including their writer rates. Each writer step consists of two independent
inserts, one into each engine. Median writer rates are 458.2–710.4 steps/s. Concurrent
inserts change contention and table growth during later cells. Reader results with a writer do not
compare equal input sizes or equal write pressure. Each measurement includes opening
and closing connections and waiting for the writer's current statement to finish.

| Shape | 1 | 2 | 4 | 8 | 12 | writer steps/s |
|---|---:|---:|---:|---:|---:|---:|
| `mc_point` | 844 | 1,536 | 2,920 | 4,323 | 4,509 |  |
| `mc_point+writer` | 753 | 1,459 | 2,762 | 3,101 | 3,345 | 710.4 |
| `mem_point` | 50 | 102 | 164 | 255 | 306 |  |
| `mem_point+writer` | 50 | 97 | 160 | 196 | 201 | 545.8 |
| `mc_scan` | 63 | 128 | 184 | 288 | 385 |  |
| `mc_scan+writer` | 66 | 118 | 181 | 266 | 324 | 482.0 |
| `mem_scan` | 62 | 114 | 227 | 315 | 350 |  |
| `mem_scan+writer` | 66 | 127 | 204 | 281 | 296 | 458.2 |

At twelve readers the non-writer medians are 4509/306 point queries/s and 385/350
scans/s for MergeColumns/Memory. Earlier writer cells have already grown the tables seen
by later shapes. These measurements do not compare equal input sizes across all cells.

### One query on many threads

These use a fresh, fixed 1M-row input. Each process reports the median of five statements;
the table below takes the median across all three complete processes.

| Query | 1 | 2 | 4 | 8 | 12 |
|---|---:|---:|---:|---:|---:|
| `mc_full_scan` | 243.3 | 131.0 | 93.5 | 64.5 | 71.3 |
| `mc_filter` | 84.7 | 42.6 | 27.6 | 15.1 | 14.7 |
| `mc_group_by` | 244.4 | 121.3 | 79.7 | 42.8 | 61.9 |
| `mc_rows` | 140.8 | 71.1 | 47.5 | 35.7 | 27.7 |
| `mc_top_10` | 325.1 | 197.3 | 136.9 | 86.8 | 88.0 |
| `mem_full_scan` | 236.5 | 128.1 | 85.9 | 54.0 | 61.6 |
| `mem_group_by` | 241.3 | 122.5 | 80.3 | 45.0 | 45.2 |
| `mem_top_10` | 307.0 | 181.6 | 121.1 | 73.2 | 69.9 |

At twelve threads, MergeColumns full scan is 71.3 versus
59.2 ms in the reference sample, range 57.5–74.0 ms.
Group-by is 61.9 versus 44.1 ms, range
41.6–72.7 ms. Both ranges include the reference
medians, while their current medians are higher. Filter is
14.7 versus 16.2 ms and row materialization
27.7 versus 28.7 ms. Memory full scan is
61.6 versus 62.5 ms and group-by
45.2 versus 65.4 ms. The sample sizes and variability limit
causal conclusions; the slower full-scan and group-by medians remain reported alongside
the improvements.

## Phase 1 Memory durability: before and after

Measured on 2026-11-03 on the same Apple M2 Pro (12 cores, 16 GiB),
macOS 13.4.1 and rustc 1.98.1. The `bench` profile was used. Three complete
before and three complete after processes ran serially for each harness under
`/usr/bin/time -l`; no project builds or tests ran beside the measurements.
Desktop load samples ranged from 6.2 to 16.6. Every workload cell and restart
check passed. The two additional after runs were pinned to the new executable
hashes after an initial binary-selection mistake; those discarded runs are not
included below.

The added `mem_persistent_insert_select` cell builds a temporary in-memory
source and measures one `INSERT SELECT` into an on-disk Memory table. Before
Phase 1 that table had no journal; after Phase 1 the measured statement encodes,
appends and synchronizes one complete frame. Existing in-memory cells do not
measure disk durability. The concurrency writer performs one MergeColumns and
one Memory insert per step, so its rates include both engines.

Each workload cell below is `median milliseconds / peak heap KiB`, before →
after. A heap range covers the three runs. Complete workload and concurrency
matrices were measured; parallel-reader and one-query tables remain comparable
to the method above and are not repeated here.

| Workload | 1,000 | 10,000 | 100,000 | 1,000,000 |
|---|---:|---:|---:|---:|
| `mc_insert_low_cardinality` | 1.5/1211 → 1.7/1211 | 12.5/1667–1692 → 12.7/1671–1694 | 125.6/4137–4200 → 129.5/3676–4206 | 1304.9/14125–15804 → 1296.4/14618–16931 |
| `mc_insert_batches` | 2.1/1633 → 2.2/1633 | 20.8/2871–2935 → 20.2/2854–2948 | 207.7/7118–7659 → 204.8/7168–7470 | 2175.3/23933–26027 → 2015.4/24495–25674 |
| `mem_insert_batches` | 2.3/1636 → 2.0/1636–1637 | 21.3/2001 → 18.7/2001–2002 | 196.3/5703 → 193.7/5704–5705 | 2019.9/43567 → 1909.2/43590 |
| `mc_full_scan` | 0.3/198 → 0.3/198 | 2.7/918 → 2.5/917–918 | 24.9/2237 → 24.3/2236–2237 | 64.3/14348–14361 → 65.9/14350–14384 |
| `mem_full_scan` | 0.3/129 → 0.3/129 | 2.5/481 → 2.5/481 | 23.7/4084 → 25.5/4084 | 61.0/41010 → 63.1/41011 |
| `mc_group_by` | 0.2/156 → 0.2/156 | 1.9/575 → 1.8/575 | 17.3/1635 → 17.8/1635 | 43.4/11428–11431 → 35.1/11430–11522 |
| `mem_group_by` | 0.2/131 → 0.2/131 | 1.8/483 → 1.8/483 | 18.1/4086 → 17.8/4086 | 37.9/41026 → 35.2/41026 |
| `mc_key_point` | 0.2/196 → 0.2/196 | 1.2/916 → 1.1/916 | 1.2/2047 → 1.2/2047 | 1.5/9889 → 1.2/9889 |
| `mem_key_point` | 0.1/127 → 0.1/127 | 1.2/478 → 1.2/478 | 12.8/4082 → 11.4/4082 | 33.4/41003 → 29.2/41003 |
| `mc_key_range` | 0.2/197 → 0.2/197 | 1.2/868 → 1.1/868 | 1.2/1928 → 1.2/1928 | 1.4/9770 → 1.1/9770 |
| `mem_key_range` | 0.2/131 → 0.2/131 | 1.2/483 → 1.1/483 | 10.4/4086 → 10.0/4086 | 18.8/41008 → 16.8/41008 |
| `mc_filter` | 0.2/162 → 0.2/162 | 1.1/580 → 1.0/580 | 10.8/1640 → 9.6/1640 | 17.5/11442 → 16.7/11442 |
| `mem_filter` | 0.1/129 → 0.1/130 | 1.0/481 → 0.9/481 | 10.0/4085 → 9.0/4085 | 21.4/41010 → 17.0/41010 |
| `mc_equi_join` | 0.6/448 → 0.5/448 | 2.9/2085 → 2.9/2085 | 26.1/15625 → 28.7/15625 | 311.5/143203 → 310.6/143203 |
| `mem_equi_join` | 0.4/466 → 0.8/466 | 2.9/2205 → 2.8/2205 | 28.5/18492 → 27.5/18492 | 311.1/175156 → 305.7/175156 |
| `mc_correlated_subquery` | 1.9/278 → 1.7/278 | 16.5/1396 → 15.7/1396 | 165.6/2622 → 162.2/2622 | 1648.6/18692 → 1615.0/18692 |
| `mem_correlated_subquery` | 1.7/139 → 1.7/139 | 16.3/490 → 16.1/490 | 165.4/4094 → 160.5/4094 | 1666.2/45334 → 1638.0/45334 |
| `mc_insert_select` | 0.6/234 → 0.5/234 | 5.1/1780 → 4.6/1781 | 45.5/12636 → 42.7/12637 | 565.0/101946 → 615.1/101969 |
| `mc_background_merge` | 0.5/441–444 → 0.5/444–460 | 3.2/2196–2210 → 2.3/2195–2199 | 20.6/11394–11409 → 19.9/11388–11394 | 186.6/33592 → 182.2/33592 |
| `mc_update_10pct` | 0.4/229–230 → 0.4/229–230 | 2.4/1144 → 2.4/1144 | 18.2/3499 → 17.3/3499 | 173.0/16375 → 170.2/16375 |
| `mc_delete_10pct` | 0.2/164 → 0.2/164 | 1.1/583 → 0.9/583 | 7.9/1643 → 7.6/1643 | 77.9/9790 → 74.5/9790 |
| `mc_delete_key_range` | 0.3/168 → 0.3/168 | 1.0/606 → 0.9/606 | 1.1/1612 → 1.0/1612 | 1.0/9445 → 1.0/9446 |
| `mem_insert_select` | 0.4/180 → 0.4/181 | 4.2/1197 → 3.7/1197 | 37.5/10479 → 36.2/10481 | 573.3/93899 → 582.4/93922 |
| `mem_persistent_insert_select` | 0.5/179 → 5.0/216 | 4.5/1196 → 9.1/1286 | 39.0/10479 → 47.0/12690 | 610.5/93899 → 578.1/127005 |
| `mem_update_10pct` | 0.1/152 → 0.1/153 | 0.8/765 → 0.8/765 | 7.4/7029 → 6.8/7029–7030 | 74.8/66298 → 75.9/66298 |
| `mem_delete_10pct` | 0.1/130 → 0.1/131 | 0.4/485 → 0.4/485 | 4.0/4109 → 4.0/4109 | 39.6/41136 → 39.2/41136 |
| `mem_delete_half` | 0.1/132 → 0.1/132 | 0.5/506 → 0.5/506 | 4.2/4117 → 4.1/4117 | 43.3/41144 → 43.7/41144 |

At 1k, 10k and 100k rows the persistent statement adds respectively 4.5 ms,
4.6 ms and 8.0 ms, dominated by per-record synchronization. At 1M rows the
median moves from 610.5 to 578.1 ms (-5.3%); this is run variability, not
evidence that journaling is faster. Every 1M durable run has 127005 KiB peak
heap instead of 93899 KiB, an additional 33106 KiB for the encoded delta and
its stream buffers. At 100k the corresponding increase is 2211 KiB.

| Process | Before peak RSS, median (range) | After peak RSS, median (range) | Before wall time, median | After wall time, median |
|---|---:|---:|---:|---:|
| `workloads.rs` | 303.8 (259.2–315.8) MiB | 332.6 (296.8–405.7) MiB | 175.21 s | 170.93 s |
| `concurrency.rs` | 192.2 (184.6–278.4) MiB | 177.1 (174.8–177.8) MiB | 136.66 s | 110.79 s |

| Writer shape | Before steps/s, median (range) | After steps/s, median (range) |
|---|---:|---:|
| `mc_point+writer` | 706.1 (650.4–772.4) | 156.5 (155.9–160.7) |
| `mc_scan+writer` | 513.6 (462.3–521.5) | 130.4 (126.8–137.8) |
| `mem_point+writer` | 541.7 (462.0–601.1) | 136.4 (132.7–141.8) |
| `mem_scan+writer` | 457.3 (445.9–462.4) | 128.2 (127.7–134.2) |

Per-statement fsync reduces writer-step medians by 72–78% across these mixed
workloads. Process-wide RSS and wall time vary for reasons besides the journal,
so they are not attributed to individual cells. No snapshot compaction or
grouped synchronization is present in these Phase 1 measurements.


## Phase 2 Memory snapshots and group commit

Measured on 2026-11-03 on the same Apple M2 Pro (12 cores, 16 GiB),
macOS 13.4.1 and rustc 1.98.1, using the `bench` profile. One complete baseline
process and three complete final processes ran serially for each harness under
`/usr/bin/time -l`; no builds, tests or other benchmark processes ran beside the
measurements. The third final process followed the second-pass concurrency review.
Every existing and added workload completed and every durability check passed.
The added reopen cells build the same rows in each representation; the snapshot
cell compacts and then appends one tail delta before reopening.

Peak RSS for `workloads.rs` was 273.3 MiB at baseline and 277.0/307.3/322.0 MiB
in the final runs; for `concurrency.rs` it was 197.1 MiB at baseline and
160.2/188.5/176.6 MiB in the final runs. Final workload wall times were
218.31/207.85/208.92 s against 176.93 s at baseline, and final concurrency wall
times were 119.92/117.73/123.01 s against 110.65 s. These totals are not direct cell comparisons: the final
harnesses include the new reopen builds and four additional seconds of grouped
writer/compaction measurements. Peak heap is reported per cell below; the
in-process Linux-only `/proc` RSS probe prints zero on this macOS host, so the
external `/usr/bin/time -l` values above are authoritative.

### Snapshot recovery and file size

Each cell is reopen wall time in milliseconds / peak heap KiB, with the three
final runs shown as a range. The restored table dominates heap; both formats
retain the same blocks after recovery.

| Rows | Journal-only | Indexed snapshot plus one delta |
|---|---:|---:|
| 1,000 | 4.0–12.4 / 144 | 5.1–5.5 / 143 |
| 10,000 | 5.2–15.2 / 535–556 | 5.1–5.2 / 534–554 |
| 100,000 | 5.8–9.0 / 4433–4439 | 5.3–9.8 / 4432–4442 |
| 1,000,000 | 47.3–56.4 / 43469 | 13.6–19.0 / 43469 |

At 1M rows snapshot recovery is 2.8–3.6 times as fast in the three paired
runs. Small datasets are dominated by fixed open costs.

| Rows | Journal bytes | Snapshot+tail bytes |
|---|---:|---:|
| 1,000 | 12,592 | 12,581 |
| 10,000 | 123,482 | 123,372 |
| 100,000 | 1,230,035 | 1,228,935 |
| 1,000,000 | 12,290,127 | 12,279,127 |

Compaction replaces all but one delta with the indexed base, so repeated
compaction leaves only subsequent journal growth rather than accumulating the
old journal. The file also stores the current base, so total file size does not
approach zero.

### Writes, scans and compaction concurrency

The persistent single-writer `INSERT SELECT` baseline was
5.0/10.0/68.9/587.1 ms for 1k/10k/100k/1M rows. Final values were
5.0–5.6/8.9–10.2/50.1–54.3/639.2–783.4 ms, with peak heap remaining
216/1287/12690/127005–127006 KiB. The 1M durable insert is 8.9–33.4% slower in
these runs; the 783.4 ms third sample is an outlier relative to 639.2/666.0 ms.
Group-commit queue bookkeeping is present even with one writer, while these
timings alone do not assign it or desktop load a measured share.

The new four-independent-writer cell completed 223.8–242.2 Memory inserts/s.
During repeated snapshot replacement, four readers had 14.934–17.180 ms median,
18.221–27.085 ms p95 and 25.263–47.059 ms maximum latency; 34–41 compactions
completed in each two-second cell. Readers continued throughout serialization
and atomic replacement.

Selected read cells (baseline → final range) prevent the new write workloads
from hiding scan changes:

| Workload | Baseline | Final range |
|---|---:|---:|
| `mem_full_scan`, 1M | 57.3 ms | 49.5–65.4 ms |
| `mem_group_by`, 1M | 44.6 ms | 37.7–41.7 ms |
| `mem_key_point`, 1M | 37.6 ms | 20.7–29.6 ms |
| concurrent `mem_full_scan`, 12 threads | 51.4 ms | 56.4–68.1 ms |
| concurrent `mem_group_by`, 12 threads | 43.5 ms | 43.8–50.3 ms |

Snapshot and group-commit code is not in the scan path, and the diff does not
change block cursors or row execution. The slower full-scan medians nevertheless
remain measured results, not a claimed improvement. Repeated processes also show
substantial unrelated MergeColumns and Memory variance; these samples do not
establish a causal share for compiler layout, desktop load or Phase 2. No
correctness or memory-growth regression accompanied the timing differences.

## Daily SQL functions: Phase 1 before and after

Measured on 2026-11-04 on the same Apple M2 Pro (12 cores, 16 GiB), macOS 13.4.1
and rustc 1.98.1, using the `bench` profile. The baseline was captured before the
function-coverage work in the same worktree, holding its unrelated existing changes
fixed. Three complete baseline and three complete final processes ran serially for
each harness under `/usr/bin/time -l`. Executables were built before the measured
series; each series used one executable. No project builds, tests or ClickHouse probes
ran beside the measurements. The one-minute desktop load was 5.58 before and 10.25
after the series.

All 29 workload rows at all four sizes completed in every process, and every durability
round-trip passed. All parallel-reader, writer, grouped-sync, snapshot and one-query
concurrency measurements completed. The tables below show the median across three
processes. A peak-heap range covers those processes; each workload value is
`median milliseconds / peak heap KiB`, baseline → final. Process RSS and wall time are
medians with their full three-process ranges.

### Process measurements

| Harness | Baseline peak RSS, MiB, median (range) | Final peak RSS, MiB, median (range) | Baseline wall time, s, median (range) | Final wall time, s, median (range) |
|---|---:|---:|---:|---:|
| `workloads` | 297.4 (295.9–297.7) | 409.4 (325.7–431.4) | 206.75 (206.16–207.49) | 208.64 (207.93–208.89) |
| `concurrency` | 188.7 (182.2–192.8) | 190.0 (183.9–210.4) | 115.38 (115.35–115.41) | 114.42 (114.40–115.22) |

### Workloads

| Workload | 1,000 | 10,000 | 100,000 | 1,000,000 |
|---|---:|---:|---:|---:|
| `mc_insert_low_cardinality` | 1.4/1212 → 1.4/1338 | 12.3/1670–1724 → 12.6/1820–1920 | 124.8/3620–4253 → 128.9/3597–4098 | 1271.7/14298–17820 → 1295.8/14455–17548 |
| `mc_insert_batches` | 2.2/1634–1635 → 2.2/1760 | 20.3/2855–2947 → 20.8/2984–3048 | 203.8/7164–7186 → 204.6/7282–7323 | 2091.8/21261–25679 → 2039.8/21640–25703 |
| `mem_insert_batches` | 2.1/1638 → 2.1/1764 | 18.9/2003 → 18.8/2129 | 200.5/5706–5707 → 194.2/5832 | 1967.1/43592 → 1961.5/43718 |
| `mc_full_scan` | 0.3/200 → 0.3/233 | 2.5/919 → 2.4/952 | 25.3/2239 → 25.2/2271 | 69.8/14348–14356 → 56.9/14381–14393 |
| `mem_full_scan` | 0.3/131 → 0.3/164 | 2.4/483 → 2.3/515 | 25.4/4086 → 23.9/4119 | 59.5/41012 → 64.9/41045 |
| `mc_group_by` | 0.2/158 → 0.2/191 | 1.8/576 → 1.8/609 | 17.7/1637 → 17.4/1669 | 32.7/11433 → 32.0/11463–11465 |
| `mem_group_by` | 0.2/133 → 0.2/166 | 1.7/485 → 1.8/517 | 17.4/4088 → 18.0/4121 | 44.0/41028 → 39.4/41060 |
| `mc_key_point` | 0.2/198 → 0.2/230 | 1.2/918 → 1.1/950 | 1.3/2048 → 1.2/2081 | 1.3/9890 → 1.3/9923 |
| `mem_key_point` | 0.1/129 → 0.1/161 | 1.3/480 → 1.2/512 | 11.9/4084 → 11.8/4116 | 21.4/41005 → 20.9/41037 |
| `mc_key_range` | 0.2/199 → 0.2/231 | 1.0/869 → 1.0/902 | 1.1/1930 → 1.1/1963 | 1.1/9772 → 1.3/9804 |
| `mem_key_range` | 0.2/133 → 0.2/165 | 1.1/484 → 1.1/517 | 10.2/4088 → 9.9/4120 | 24.4/41010 → 17.2/41042 |
| `mc_filter` | 0.2/163 → 0.2/196 | 1.0/582 → 1.0/615 | 9.8/1642 → 9.6/1675 | 17.9/11443–11445 → 16.5/11477–11478 |
| `mem_filter` | 0.1/131 → 0.1/164 | 1.0/483 → 1.0/515 | 9.9/4086 → 9.6/4119 | 17.3/41011 → 16.7/41044 |
| `mc_equi_join` | 0.5/449 → 0.5/482 | 2.8/2086 → 2.8/2119 | 27.8/15627 → 26.7/15659 | 308.0/143205 → 298.5/143237 |
| `mem_equi_join` | 0.5/467 → 0.5/500 | 2.9/2207 → 3.0/2240 | 28.1/18494 → 28.1/18527 | 313.4/175157 → 298.8/175190 |
| `mc_correlated_subquery` | 1.7/279 → 1.8/312 | 15.8/1398 → 16.0/1431 | 161.4/2623 → 159.5/2656 | 1605.7/18694 → 1620.6/18727 |
| `mem_correlated_subquery` | 1.7/140 → 1.7/173 | 16.1/492 → 16.1/525 | 163.3/4095 → 163.4/4128 | 1645.7/45336 → 1613.9/45368 |
| `mc_insert_select` | 0.5/236 → 0.5/269 | 4.4/1782 → 4.3/1815 | 43.3/12639 → 43.2/12672 | 686.3/101971 → 735.4/102004 |
| `mc_background_merge` | 0.5/443 → 0.5/469–482 | 2.1/2198–2219 → 2.2/2229–2239 | 19.1/11392–11411 → 19.1/11424–11428 | 182.9/33593 → 181.7/33626 |
| `mc_update_10pct` | 0.4/231 → 0.4/264 | 2.4/1145 → 2.3/1178 | 17.6/3501 → 17.6/3534 | 168.6/16376 → 168.4/16409 |
| `mc_delete_10pct` | 0.2/165 → 0.2/198 | 0.9/584 → 0.9/617 | 7.6/1645 → 7.6/1678 | 74.1/9792 → 73.7/9824 |
| `mc_delete_key_range` | 0.3/170 → 0.3/203 | 1.0/608 → 0.9/641 | 1.0/1614 → 0.9/1647 | 1.1/9447 → 1.0/9480 |
| `mem_insert_select` | 0.4/182 → 0.4/215 | 3.8/1199 → 3.8/1231 | 38.3/10483 → 37.2/10515 | 726.5/93924 → 612.8/93957 |
| `mem_persistent_insert_select` | 4.9/218 → 5.0/250 | 8.9/1288 → 9.1/1321 | 46.2/12692 → 47.1/12724 | 681.5/127007 → 749.4/127040 |
| `mem_update_10pct` | 0.1/154 → 0.1/187 | 0.8/766–767 → 0.7/799 | 7.5/7031 → 6.9/7063–7064 | 74.7/66299 → 72.9/66332 |
| `mem_delete_10pct` | 0.1/132 → 0.1/165 | 0.4/486 → 0.4/519 | 3.9/4111 → 3.9/4144 | 38.8/41137 → 39.0/41170 |
| `mem_delete_half` | 0.1/134 → 0.1/166 | 0.5/507 → 0.5/540 | 4.2/4119 → 4.1/4152 | 42.6/41145 → 42.8/41178 |
| `mem_reopen_journal` | 4.7/145 → 5.1/177 | 5.2/537–553 → 5.2/569–581 | 6.3/4435–4443 → 5.8/4468–4491 | 30.2/43470 → 30.8/43502 |
| `mem_reopen_snapshot` | 5.2/144 → 5.0/176 | 5.0/535–548 → 6.3/567–581 | 5.6/4434–4464 → 5.8/4464–4489 | 13.6/43470 → 12.9/43501–43502 |

### Parallel readers

Values are baseline → final aggregate reader queries/s. The writer rate is the mean
of its five cells, followed by the median across the three processes.

| Shape | 1 | 2 | 4 | 8 | 12 | Writer steps/s |
|---|---:|---:|---:|---:|---:|---:|
| `mc_point` | 837 → 858 | 1639 → 1696 | 3052 → 3332 | 4806 → 5985 | 5185 → 6171 |  |
| `mc_point+writer` | 825 → 847 | 1615 → 1670 | 3041 → 3187 | 4434 → 5360 | 4329 → 5376 | 165.3 → 166.5 |
| `mem_point` | 53 → 52 | 105 → 105 | 197 → 203 | 294 → 326 | 326 → 345 |  |
| `mem_point+writer` | 53 → 53 | 103 → 104 | 188 → 195 | 272 → 303 | 304 → 334 | 140.3 → 141.5 |
| `mc_scan` | 71 → 72 | 142 → 143 | 259 → 272 | 403 → 437 | 423 → 461 |  |
| `mc_scan+writer` | 70 → 71 | 138 → 142 | 258 → 267 | 381 → 412 | 417 → 432 | 136.2 → 124.5 |
| `mem_scan` | 71 → 72 | 143 → 143 | 266 → 270 | 411 → 425 | 432 → 462 |  |
| `mem_scan+writer` | 72 → 72 | 140 → 142 | 264 → 269 | 396 → 410 | 413 → 440 | 143.5 → 131.7 |

Memory grouped sync, independent inserts/s: 241.4 (238.8–242.8) → 236.4
(220.6–241.0). Snapshot readers had median latency 14.992 → 14.403 ms, p95
17.968 → 16.490 ms and maximum 24.160 → 21.521 ms; compactions per two-second
cell were 42 (41–43) → 45 (44–47).

### One query on many threads

Each value is baseline → final median milliseconds at the stated `max_workers`.

| Query | 1 | 2 | 4 | 8 | 12 |
|---|---:|---:|---:|---:|---:|
| `mc_full_scan` | 246.2 → 241.3 | 129.2 → 124.4 | 93.5 → 80.3 | 60.1 → 54.5 | 63.7 → 48.8 |
| `mc_filter` | 86.2 → 84.6 | 42.7 → 42.7 | 27.8 → 27.2 | 14.4 → 14.2 | 14.9 → 14.3 |
| `mc_group_by` | 244.8 → 232.2 | 123.8 → 123.9 | 80.6 → 79.2 | 42.6 → 43.5 | 43.0 → 42.6 |
| `mc_rows` | 138.5 → 137.6 | 72.1 → 70.7 | 47.7 → 45.7 | 28.5 → 23.4 | 28.8 → 24.1 |
| `mc_top_10` | 345.5 → 329.5 | 195.4 → 189.3 | 134.2 → 126.5 | 83.5 → 71.0 | 91.8 → 71.6 |
| `mem_full_scan` | 238.5 → 232.8 | 128.3 → 127.3 | 90.7 → 84.9 | 67.4 → 62.5 | 60.4 → 66.2 |
| `mem_group_by` | 245.8 → 232.6 | 127.7 → 122.3 | 87.8 → 80.5 | 50.1 → 52.9 | 51.0 → 50.6 |
| `mem_top_10` | 324.2 → 319.0 | 185.4 → 184.5 | 124.9 → 123.2 | 74.0 → 71.4 | 72.6 → 68.3 |

### Interpretation and diagnostics

The median per-cell peak-heap change is +33 KiB. This fixed overhead is consistent
with the larger immutable function registry owned by each planner; it does not scale
with the row count. To investigate the higher Cargo-launched workload RSS, the saved
baseline and final executables were then run directly and serially under
`/usr/bin/time -l`, without Cargo. Baseline/final peak RSS was 287.9/293.7 MiB and
wall time was 204.71/205.96 s. Thus the direct comparison shows +5.8 MiB (+2.0%),
not the +112.0 MiB median difference from the Cargo-launched series. The latter is
retained in the process table but is not attributed to function state.

The same direct pair did not reproduce several small-cell slowdowns. At 10k rows,
snapshot reopen was 5.5 → 5.1 ms rather than 5.0 → 6.3 ms; at 1k, journal reopen was
5.2 → 5.0 ms rather than 4.7 → 5.1 ms. The 1M key-range result was 1.1 → 1.1 ms,
and the 100k Memory group-by was 17.9 → 17.7 ms. Other small-cell percentage changes
are at most a few tenths of a millisecond. The direct 1M durable Memory insert was
795.2 → 597.0 ms, rather than the slower complete-matrix median. These diagnostics
do not replace any complete-matrix entry.

Three further direct baseline/final pairs were run for each of the two conspicuous 1M
read/write cells. Memory full scan was 61.2 → 63.3 ms by median, with ranges
46.4–69.2 and 53.0–66.2 ms: the ranges overlap, and the focused change is smaller than
the complete-matrix 59.5 → 64.9 ms. MergeColumns INSERT SELECT was 595.8 → 682.2 ms,
with ranges 593.4–602.5 and 574.7–741.7 ms. Its slower median and wide final range
remain an observed timing result. This phase does not change storage, compression,
INSERT SELECT, or its row loop, and registry construction is not per-row work; these
measurements do not establish a cause for the residual difference.

The mixed-writer results also remain reported rather than normalized away. Point-writer
rates are stable, while scan-writer rates fall alongside higher reader throughput;
grouped-sync ranges overlap. The isolated one-query regressions at twelve-thread
Memory full scan and eight-thread Memory group-by likewise have no new per-row branch
in this phase. All correctness, durability and concurrency checks passed. The evidence
does not show a broad timing or retained-memory regression, but it also does not
justify claiming that every individual timing cell is unchanged.

## Mainstream data structures and time: Phase 2 before and after

Measured on 2026-11-05 on the same Apple M2 Pro (12 cores, 16 GiB), macOS 13.4.1
and rustc 1.98.1, using the `bench` profile. The baseline was captured before the
Phase 2 function work in the same worktree, with unrelated existing changes held fixed.
Three complete baseline and three complete final processes ran serially for each
harness under `/usr/bin/time -l`; no tests, builds or ClickHouse probes ran alongside
the measured processes. All 29 workload rows completed at every size, every durability
round-trip passed, and all concurrency measurements completed.

Each workload cell is `median milliseconds / peak heap KiB`, baseline → final, across
three processes. A heap range covers those processes. The phase adds function-registry
entries and generic expression/execution capabilities, not storage or mutation engines.
The small positive heap shift in most cells is therefore reported separately from timing;
neither timing nor heap alone assigns a cause.

### Process measurements

The Cargo-launched first and third final workload processes recompiled project crates;
the second reused the build. Their process-wide RSS includes that compiler work and is
not a clean measure of the benchmark executable.

| Harness | Baseline peak RSS, MiB, median (range) | Final peak RSS, MiB, median (range) | Baseline wall time, s, median (range) | Final wall time, s, median (range) |
|---|---:|---:|---:|---:|
| `workloads` | 285.9 (274.4–297.0) | 503.4 (314.0–539.1) | 210.90 (210.87–225.17) | 224.90 (207.60–232.71) |
| `concurrency` | 184.1 (161.8–199.0) | 179.9 (178.7–467.3) | 115.55 (115.10–115.61) | 115.85 (115.55–133.37) |

The saved baseline and final executables were then run directly and serially under
`/usr/bin/time -l`, without Cargo. Direct workload peak RSS was 305.4 → 308.7 MiB
(+1.1%) and wall time was 208.20 → 208.90 s. Direct concurrency peak RSS was
211.5 → 195.1 MiB and wall time was 115.08 → 116.27 s. These direct measurements,
not the compiler-contaminated Cargo maxima, are the meaningful process-RSS comparison.
They do not replace any per-cell measurement below.

### Workloads

| Workload | 1,000 | 10,000 | 100,000 | 1,000,000 |
|---|---:|---:|---:|---:|
| `mc_background_merge` | 0.6/477–479 → 0.5/520–540 | 2.2/2231–2252 → 2.3/2277–2284 | 19.5/11423–11445 → 19.5/11467–11490 | 184.0/33627 → 189.3/33672 |
| `mc_correlated_subquery` | 1.8/313 → 1.8/362 | 17.2/1432 → 16.9/1480 | 171.9/2657 → 161.1/2706 | 1633.5/18728 → 1641.3/18776 |
| `mc_delete_10pct` | 0.2/199 → 0.3/241 | 0.9/618 → 1.5/660 | 7.8/1679 → 9.2/1721 | 77.5/9825 → 91.8/9868 |
| `mc_delete_key_range` | 0.3/204 → 0.3/246 | 1.3/642 → 1.2/684 | 1.0/1648 → 1.2/1690 | 1.2/9481 → 1.3/9523 |
| `mc_equi_join` | 0.6/483 → 0.5/529 | 2.9/2120 → 2.9/2166 | 28.3/15660 → 28.3/15706 | 304.2/143238 → 312.2/143285 |
| `mc_filter` | 0.2/197 → 0.2/243 | 1.1/616 → 1.1/662 | 10.3/1676 → 9.9/1722 | 17.2/11478–11573 → 17.2/11524–11620 |
| `mc_full_scan` | 0.3/234 → 0.3/279 | 2.5/953 → 2.5/998 | 25.3/2271–2272 → 24.8/2317–2318 | 72.7/14272–14478 → 78.7/14424–14462 |
| `mc_group_by` | 0.3/192 → 0.3/237 | 1.8/610 → 1.9/655 | 16.7/1670 → 18.4/1716 | 34.5/11463–11465 → 37.0/11512 |
| `mc_insert_batches` | 2.2/1761 → 2.2/1804 | 20.7/1873–2998 → 20.3/3025–3087 | 219.6/7084–7359 → 214.1/7155–7424 | 2197.8/25001–27041 → 2140.2/24760–29187 |
| `mc_insert_low_cardinality` | 1.4/1339 → 1.4/1381 | 12.6/1823–1909 → 12.5/1438–1967 | 130.7/4075–4128 → 132.6/3778–3994 | 1385.6/14097–15069 → 1360.2/13951–17119 |
| `mc_insert_select` | 0.6/270 → 0.6/315 | 4.7/1816 → 4.8/1861 | 43.4/12673 → 43.3/12718 | 691.5/102005 → 624.9/102050 |
| `mc_key_point` | 0.2/231 → 0.2/276 | 1.2/951 → 1.2/997 | 1.3/2082 → 1.2/2127 | 1.3/9924 → 1.3/9969 |
| `mc_key_range` | 0.2/232 → 0.2/278 | 1.1/903 → 1.1/949 | 1.2/1964 → 1.2/2010 | 1.2/9805 → 1.3/9852 |
| `mc_update_10pct` | 0.4/265 → 0.4/307–308 | 2.4/1179–1180 → 2.5/1222 | 17.7/3535 → 20.5/3577 | 172.3/16410 → 198.7/16453 |
| `mem_correlated_subquery` | 1.7/174 → 1.7/223 | 16.2/526 → 16.3/574 | 167.1/4129 → 160.9/4178 | 1686.0/45369 → 1664.3/45418 |
| `mem_delete_10pct` | 0.1/166 → 0.1/208 | 0.4/520 → 0.6/562 | 4.2/4144 → 6.1/4187 | 41.8/41171 → 60.7/41213 |
| `mem_delete_half` | 0.1/167 → 0.1/210 | 0.5/541 → 0.8/583 | 4.4/4153 → 6.6/4195 | 44.4/41179 → 64.2/41222 |
| `mem_equi_join` | 0.5/501 → 0.4/547 | 2.8/2241 → 2.9/2287 | 28.5/18528 → 28.6/18574 | 309.2/175191 → 312.8/175237 |
| `mem_filter` | 0.1/165 → 0.1/212 | 0.9/516 → 1.0/563 | 9.3/4120 → 9.3/4167 | 17.4/41045 → 17.7/41092 |
| `mem_full_scan` | 0.3/165 → 0.3/210 | 2.6/516 → 2.5/562 | 24.6/4120 → 25.1/4166 | 63.8/41046 → 71.7/41092 |
| `mem_group_by` | 0.2/167 → 0.2/212 | 1.7/518 → 1.9/563 | 18.2/4122 → 19.4/4167 | 43.4/41061 → 36.0/41108 |
| `mem_insert_batches` | 2.1/1765 → 2.3/1807 | 20.4/2130 → 20.5/2172 | 208.6/5833 → 194.7/5876 | 2022.1/43719 → 2002.7/43761 |
| `mem_insert_select` | 0.4/216 → 0.4/261 | 3.9/1232 → 3.8/1278 | 38.4/10516 → 38.5/10561 | 578.2/93958 → 639.5/94003 |
| `mem_key_point` | 0.1/162 → 0.1/207 | 1.2/513 → 1.2/559 | 12.2/4117 → 11.5/4162 | 22.3/41038 → 25.2/41083 |
| `mem_key_range` | 0.2/166 → 0.2/213 | 1.1/518 → 1.1/565 | 10.4/4121 → 10.1/4169 | 20.1/41043 → 17.4/41091 |
| `mem_persistent_insert_select` | 5.0/251 → 5.1/296 | 9.4/1322 → 9.0/1367 | 47.1/12725 → 49.1/12770 | 679.5/127041 → 674.8/127086 |
| `mem_reopen_journal` | 5.1/178 → 5.0/219 | 8.2/570 → 5.1/611 | 6.0/4468–4482 → 5.9/4510–4523 | 45.1/43503 → 46.5/43544 |
| `mem_reopen_snapshot` | 9.1/177 → 5.3/218 | 8.2/572–574 → 5.5/609–621 | 7.3/4463–4485 → 10.6/4505–4511 | 17.9/43503 → 18.4/43544 |
| `mem_update_10pct` | 0.1/188 → 0.1/230 | 0.8/800 → 1.0/843 | 7.6/7064–7065 → 9.7/7107 | 75.4/66333 → 95.8/66376 |

The direct pair confirms that the largest Memory mutation slowdowns are not Cargo
artifacts: `mem_delete_10pct` was 39.6 → 84.6 ms, `mem_delete_half` 44.4 → 92.2 ms
and `mem_update_10pct` 76.1 → 120.9 ms at 1M rows. Those are measured regressions,
not results normalized away. Phase 2 does not change the mutation implementation, and
these timings do not establish a causal share for compiler layout, desktop load or the
mixed worktree's unrelated changes. Other cells also vary: direct `mc_insert_select`
was 601.3 → 600.1 ms while direct `mem_group_by` was 37.9 → 43.5 ms, so the complete-matrix
median improvement in either cell is not a general performance claim.

### Parallel readers

Values are baseline → final aggregate reader queries/s. Writer rates are medians across
three processes. Writer cells grow the tables and do not compare equal input sizes.

| Shape | 1 | 2 | 4 | 8 | 12 | Writer steps/s |
|---|---:|---:|---:|---:|---:|---:|
| `mc_point` | 813.0 → 805.0 | 1568.0 → 1600.0 | 3074.0 → 2862.0 | 4293.0 → 4294.0 | 3970.0 → 4477.0 |  |
| `mc_point+writer` | 833.0 → 814.0 | 1608.0 → 1579.0 | 3008.0 → 2941.0 | 3926.0 → 4068.0 | 4068.0 → 4023.0 | 158.9 → 163.9 |
| `mem_point` | 51.0 → 51.0 | 99.0 → 102.0 | 186.0 → 197.0 | 285.0 → 291.0 | 309.0 → 315.0 |  |
| `mem_point+writer` | 50.0 → 52.0 | 99.0 → 103.0 | 187.0 → 187.0 | 272.0 → 271.0 | 284.0 → 268.0 | 140.6 → 141.8 |
| `mc_scan` | 70.0 → 71.0 | 141.0 → 141.0 | 257.0 → 256.0 | 366.0 → 384.0 | 409.0 → 418.0 |  |
| `mc_scan+writer` | 69.0 → 71.0 | 137.0 → 139.0 | 226.0 → 255.0 | 323.0 → 367.0 | 371.0 → 399.0 | 124.6 → 134.9 |
| `mem_scan` | 70.0 → 69.0 | 141.0 → 140.0 | 266.0 → 262.0 | 411.0 → 400.0 | 433.0 → 423.0 |  |
| `mem_scan+writer` | 72.0 → 71.0 | 142.0 → 139.0 | 251.0 → 251.0 | 379.0 → 359.0 | 389.0 → 392.0 | 129.2 → 128.3 |

Memory grouped sync medians were 242.8 → 213.3 independent inserts/s. Readers during
compaction had 14.733 → 15.205 ms median latency, 18.625 → 19.555 ms p95 and
25.867 → 30.653 ms maximum; the three final processes completed 41, 38 and 39
compactions respectively. The grouped-sync and compaction results are recorded as
observed concurrency behavior, not isolated to function execution.

### One query on many threads

Each value is baseline → final median milliseconds at the stated `max_workers`, across
three complete processes with five statements per process.

| Query | 1 | 2 | 4 | 8 | 12 |
|---|---:|---:|---:|---:|---:|
| `mc_full_scan` | 249.9 → 245.0 | 136.5 → 130.5 | 89.4 → 90.8 | 68.1 → 65.3 | 62.8 → 64.3 |
| `mc_filter` | 86.3 → 84.8 | 42.3 → 41.6 | 27.7 → 28.5 | 15.3 → 14.8 | 14.7 → 14.9 |
| `mc_group_by` | 243.2 → 239.2 | 123.7 → 120.7 | 79.7 → 79.1 | 42.1 → 41.7 | 43.0 → 41.4 |
| `mc_rows` | 141.0 → 142.6 | 69.6 → 69.9 | 46.1 → 46.1 | 28.2 → 28.4 | 28.1 → 28.6 |
| `mc_top_10` | 343.7 → 361.4 | 196.0 → 194.7 | 140.1 → 137.7 | 88.2 → 84.2 | 107.7 → 89.9 |
| `mem_full_scan` | 240.0 → 232.7 | 128.5 → 124.0 | 90.4 → 86.3 | 63.1 → 56.0 | 64.3 → 52.8 |
| `mem_group_by` | 245.2 → 238.6 | 129.6 → 125.3 | 83.9 → 84.3 | 42.9 → 48.4 | 49.8 → 49.7 |
| `mem_top_10` | 331.9 → 346.6 | 187.7 → 187.3 | 128.8 → 124.9 | 69.9 → 69.7 | 66.7 → 67.5 |

All correctness, durability and concurrency checks passed. Direct process memory is
stable within 1.1% for workloads and lower for concurrency, but several mutation and
individual timing cells are slower. These results do not justify a blanket no-regression
claim; they preserve the regressions and the limits of causal attribution explicitly.

## Phase 3 aggregate and window functions

Measured on 2026-11-04 on the same Apple M2 Pro (12 cores, 16 GiB), macOS 13.4.1
and rustc 1.98.1. One complete current-workspace process ran each harness serially
under `/usr/bin/time -l`, using the `bench` profile and the harness defaults. All 32
workload rows completed, the durability round-trip and reopen checks passed, and all
parallel-reader and one-query cells completed. No project test or ClickHouse probe ran
alongside the measurements. An idle development server was stopped during the workload
run, so these are current-workspace observations rather than a controlled before/after
attribution.

The harness's `/proc/self/status` RSS probe is Linux-only and prints zero on macOS.
The external measurements below therefore use `maximum resident set size` from
`/usr/bin/time -l`; peak heap in each workload cell comes from the harness allocator.

| Measurement | Starting spot-check | Current |
|---|---:|---:|
| `mc_group_by`, 1M rows, one worker | 41.4 ms / 11558 KiB | 36.8 ms / 11511 KiB |
| `mem_group_by`, 1M rows, one worker | 50.0 ms / 41060 KiB | 37.9 ms / 41108 KiB |
| `mc_group_by`, 1M rows, 12 workers | 42.7 ms | 42.9 ms |
| `mem_group_by`, 1M rows, 12 workers | 48.8 ms | 44.4 ms |
| Workload process peak RSS | not measured in that spot-check | 534,396,928 bytes (509.7 MiB) |
| Concurrency process peak RSS | not measured in that spot-check | 187,826,176 bytes (179.1 MiB) |

At twelve readers, `mc_point`/`mem_point` were 4570/247 queries/s and
`mc_scan`/`mem_scan` were 396/388 queries/s. Memory grouped sync reached 230.4
independent inserts/s; readers during compaction saw 15.569 ms median, 18.357 ms p95
and 24.181 ms maximum latency. The concurrency process ran 42 compactions.

Phase 3 changes function kernels and window planning rather than storage, compression,
or INSERT paths. Other workload cells remain mixed, so this single complete run does not
establish a cause for every timing difference or justify a blanket no-regression claim.
The group-by spot-checks above show no regression in those cells; the full harness and
memory measurements are recorded here rather than reduced to that conclusion.

## Phase 4 local and generated table sources

Measured on 2026-11-05 on the same Apple M2 Pro (12 cores, 16 GiB), macOS 13.4.1 and
rustc 1.98.1. The saved pre-Phase-4 and final executables ran serially in that order
under `/usr/bin/time -lp`, with harness defaults and no concurrent compilation, tests or
ClickHouse probes. Every workload cell, durability check, parallel-reader cell and
one-query cell completed. The in-harness Linux RSS probe prints zero on macOS, so process
memory below is the external `maximum resident set size`; per-cell peak heap comes from
the harness allocator.

| Measurement | Baseline | Final | Change |
|---|---:|---:|---:|
| Workload wall time | 226.87 s | 207.81 s | -8.4% |
| Workload process peak RSS | 308,379,648 bytes | 335,888,384 bytes | +8.9% |
| Concurrency wall time | 114.54 s | 115.93 s | +1.2% |
| Concurrency process peak RSS | 210,370,560 bytes | 186,843,136 bytes | -11.2% |
| `mc_group_by`, 1M rows, one worker | 42.2 ms / 11466 KiB | 30.0 ms / 11512 KiB | -28.9% |
| `mem_group_by`, 1M rows, one worker | 53.8 ms / 41061 KiB | 36.2 ms / 41108 KiB | -32.7% |

The results are mixed rather than a blanket improvement. At 1M rows,
`mem_update_10pct` was 81.0 → 119.9 ms, `mem_delete_10pct` 41.3 → 84.2 ms and
`mem_delete_half` 44.0 → 90.8 ms; `mem_correlated_subquery` was 1718.4 → 1779.6 ms.
These mutation and correlated-query paths were not changed by Phase 4, and one
before/after sample does not attribute their variance to a particular cause. The 8.9%
workload RSS increase is retained explicitly; the roughly 46 KiB per-cell heap increase
is consistent with fixed registry growth but does not explain the whole process delta.

At twelve readers, `mc_point` was 5017 → 5895 queries/s, `mem_point` 321 → 339,
`mc_scan` 390 → 465 and `mem_scan` 399 → 446. Memory grouped sync reached 231.8 → 236.3
independent inserts/s; compaction-reader p95 latency was 18.982 → 19.603 ms. In the
one-query twelve-worker cells, `mc_full_scan` was 63.9 → 45.9 ms, `mem_full_scan`
53.9 → 54.3 ms and `mc_rows` 27.7 → 23.8 ms. These mixed cells are reported without
claiming that the overall wall-time difference establishes a regression or its cause.
