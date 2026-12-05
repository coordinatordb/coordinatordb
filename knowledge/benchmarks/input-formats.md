# Benchmarks: local formatted input

Phase 1 of `plans/url-input-formats.md` replaced CSV/TSV-to-SQL-to-parser conversion with direct typed field decoding. These measurements compare the same benchmark executable workload immediately before and after that change.

## Machine and method

| | |
|---|---|
| CPU | Apple M2 Pro, 12 cores (8 performance, 4 efficiency) |
| RAM | 16 GiB |
| OS | macOS 13.4.1 (22F770820d) |
| Rust | rustc 1.98.1 (48a229cea 2026-09-01), `bench` profile |

`crates/coordinator/benches/formatted_input.rs` generates deterministic rows with `id Int64`, `score Float64`, and `s String`, then reads them with an explicit schema through `file()`. It measures plain CSV and gzip parsing, plus `INSERT SELECT` into Memory and MergeColumns. Each cell is the median of three runs. Peak heap is measured by the benchmark's global allocator; fixture/catalog allocations still live at a cell's start are included.

The before/after executables were run directly under `/usr/bin/time -l`, so the reported resident memory does not include Cargo or compilation. A second 100k repeat and a 1M-row run checked stability and scaling. Other system activity makes wall-clock rates approximate, but the throughput difference is much larger than run-to-run variation.

## 100,000 rows

| Workload | Before, rows/s | After, rows/s | Speedup | Heap before/after, KiB |
|---|---:|---:|---:|---:|
| Parse CSV | 278,407 | 1,486,887 | 5.34x | 3,382 / 3,327 |
| INSERT CSV, Memory | 271,979 | 1,309,591 | 4.82x | 12,548 / 12,549 |
| INSERT CSV, MergeColumns | 273,794 | 1,490,881 | 5.45x | 8,432 / 8,433 |
| Parse gzip CSV | 278,616 | 1,479,096 | 5.31x | 3,460 / 3,405 |
| INSERT gzip CSV, Memory | 271,367 | 1,337,444 | 4.93x | 12,549 / 12,549 |
| INSERT gzip CSV, MergeColumns | 274,185 | 1,444,935 | 5.27x | 8,432 / 8,433 |

The 100k direct-run maximum resident set was 46.9–47.8 MiB before and 53.3–60.0 MiB after. With `MallocNanoZone=0`, one pair measured 43.5 MiB before and 53.5 MiB after. This process-lifetime RSS measurement includes allocator retention and destination-table blocks that have already been dropped, so it does not isolate retained input state.

## 1,000,000 rows

| Workload | Before, rows/s | After, rows/s | Speedup | Heap before/after, KiB |
|---|---:|---:|---:|---:|
| Parse CSV | 273,855 | 1,483,615 | 5.42x | 31,507 / 31,452 |
| INSERT CSV, Memory | 268,032 | 1,379,760 | 5.15x | 121,989 / 121,989 |
| INSERT CSV, MergeColumns | 270,819 | 1,453,568 | 5.37x | 80,587 / 80,579 |
| Parse gzip CSV | 273,481 | 1,448,112 | 5.30x | 31,585 / 31,530 |
| INSERT gzip CSV, Memory | 270,232 | 1,382,052 | 5.11x | 121,989 / 121,990 |
| INSERT gzip CSV, MergeColumns | 269,556 | 1,419,351 | 5.27x | 80,661 / 80,653 |

At this size, `/usr/bin/time -l` reported maximum RSS of 148,176,896 bytes before and 203,423,744 bytes after, but its separate `peak memory footprint` metric improved from 109,708,736 to 101,910,144 bytes. Per-workload live/peak heap is equal or slightly lower after the change. The RSS increase is recorded rather than attributed to parsing without evidence; the allocator-backed measurements do not show an input-retention regression. Inference is independently bounded by configuration, and execution retains only read/decompression state, one bounded record, and the bounded pending queue.

The general `workloads` and `concurrency` harnesses were also run before and after the change; their full outputs and comparison are recorded in the Phase 1 verification section of `plans/url-input-formats.md`.

## Recheck after hardening

The final registry, preview, confinement, and binary-decoder fixes were followed by another direct 100k-row run. Parsing reached 1,459,436 rows/s, Memory CSV INSERT 1,280,212 rows/s, MergeColumns CSV INSERT 1,383,054 rows/s, and gzip parsing 1,412,917 rows/s. Peak heap was 3,312 KiB for parsing and 12,549 KiB for Memory INSERT; maximum RSS was 51,363,840 bytes. These results are consistent with the original post-change measurements above.


## Phase 2: loopback HTTP input

Phase 2 added `url()` and extended the same benchmark with explicit-structure loopback HTTP GETs. The server and client run in one benchmark process; each reported cell is still the median of three 100,000-row runs. HTTP results therefore include loopback transport and response handling, while local results include file I/O. All paths use the same typed CSV decoder and destination tables.

The pre-change executable was built before the Phase 2 edits and run directly under `/usr/bin/time -l`. Baseline local results were 1,455,142 rows/s for CSV parsing, 1,341,860 for gzip CSV parsing, 1,316,008 for Memory CSV INSERT, and 1,437,455 for MergeColumns CSV INSERT. Peak heap was 3,312, 3,389, 12,549, and 8,433 KiB, respectively; maximum RSS was 48,414,720 bytes and peak memory footprint was 20,546,816 bytes.

| Workload | After, rows/s | Peak heap, KiB |
|---|---:|---:|
| Parse local CSV | 1,449,766 | 2,982 |
| Parse HTTP CSV | 1,467,566 | 3,234 |
| INSERT local CSV, Memory | 1,303,790 | 12,224 |
| INSERT HTTP CSV, Memory | 1,225,466 | 12,225 |
| INSERT local CSV, MergeColumns | 1,364,168 | 8,108 |
| INSERT HTTP CSV, MergeColumns | 1,367,335 | 8,109 |
| Parse local gzip CSV | 1,365,521 | 3,060 |
| Parse HTTP gzip CSV | 1,382,179 | 3,312 |
| INSERT local gzip CSV, Memory | 1,239,960 | 12,225 |
| INSERT HTTP gzip CSV, Memory | 1,222,222 | 12,226 |
| INSERT local gzip CSV, MergeColumns | 1,281,402 | 8,108 |
| INSERT HTTP gzip CSV, MergeColumns | 1,310,473 | 8,109 |

The final direct run took 11.01 seconds, with maximum RSS of 70,909,952 bytes and peak memory footprint of 19,842,496 bytes. The RSS values are not an isolated input-retention comparison: the post-change executable links the HTTP/TLS stack and performs twice as many workloads, including HTTP fixture servers. Live peak heap remains bounded and close to the local baseline. Loopback HTTP throughput is within normal run-to-run variation of local input in this fixture; these numbers are not a claim about internet transfer rates.

The final general Phase 2 before/after harnesses completed in 220.74 -> 220.29 seconds for `workloads` and 117.55 -> 116.82 seconds for `concurrency`. Maximum RSS was 295,518,208 -> 358,547,456 bytes and 179,355,648 -> 191,348,736 bytes, respectively, while macOS peak memory footprint was 249,923,840 -> 230,017,600 and 188,319,680 -> 176,457,536 bytes. The HTTP/TLS dependency is linked into the post-change binaries, so process-lifetime RSS is not attributed to retained URL buffers without further evidence. The general workload does not execute URL input, its total runtime did not regress, and the explicit URL measurements above show bounded live heap.


## Phase 3: hardening recheck

Phase 3 changed integration fixtures, documentation, and URL function metadata, but no execution, transport, decoder, conversion, or storage code. The same direct 100,000-row benchmark was run immediately before and after those changes on the machine described above. Each cell is the median of three runs; peak heap is before -> after in KiB.

| Workload | Before, rows/s | After, rows/s | Peak heap, KiB |
|---|---:|---:|---:|
| Parse local CSV | 1,477,675 | 1,410,077 | 2,982 -> 2,984 |
| Parse HTTP CSV | 1,401,331 | 1,461,693 | 3,234 -> 3,236 |
| INSERT local CSV, Memory | 1,284,713 | 1,265,791 | 12,224 -> 12,226 |
| INSERT HTTP CSV, Memory | 1,297,633 | 1,301,307 | 12,225 -> 12,227 |
| INSERT local CSV, MergeColumns | 1,302,908 | 1,321,453 | 8,108 -> 8,110 |
| INSERT HTTP CSV, MergeColumns | 1,361,463 | 1,333,933 | 8,109 -> 8,111 |
| Parse local gzip CSV | 1,361,504 | 1,399,222 | 3,060 -> 3,062 |
| Parse HTTP gzip CSV | 1,334,609 | 1,415,515 | 3,312 -> 3,314 |
| INSERT local gzip CSV, Memory | 1,232,441 | 1,248,096 | 12,225 -> 12,227 |
| INSERT HTTP gzip CSV, Memory | 1,264,805 | 1,190,180 | 12,226 -> 12,228 |
| INSERT local gzip CSV, MergeColumns | 1,334,549 | 1,300,556 | 8,108 -> 8,110 |
| INSERT HTTP gzip CSV, MergeColumns | 1,249,112 | 1,317,837 | 8,109 -> 8,111 |

The first direct run took 4.07 -> 4.85 seconds. Maximum RSS was 58,736,640 -> 64,897,024 bytes, while macOS peak memory footprint was 26,510,656 -> 21,874,240 bytes. A second before -> after pair took 3.89 -> 3.94 seconds, so the initial elapsed-time difference did not repeat. Its maximum RSS was 54,165,504 -> 58,245,120 bytes and peak memory footprint was 21,743,040 -> 25,855,424 bytes. Input-path throughput differences are mixed and per-cell peak heap changed by only 2 KiB, so these measurements show no retained-input regression. Process-lifetime RSS is not attributed to URL buffers without evidence.

Three general `workloads` comparisons took 213.12 -> 225.36, 210.77 -> 225.94, and 209.38 -> 222.95 seconds; the last pair ran the after executable first. The after binary retired about 8% more instructions in every pair, so the 6–7% elapsed-time difference is repeatable and is not a run-order effect. Per-cell peak heap across all three pairs ranged from 208 to 175,238 KiB before and from 210 to 175,240 KiB after. The three maximum RSS before -> after values were 296,288,256 -> 273,465,344, 286,998,528 -> 299,384,832, and 312,000,512 -> 329,351,168 bytes; peak memory footprint was 256,166,080 -> 254,675,392, 255,166,848 -> 242,321,792, and 245,172,608 -> 246,368,768 bytes. The durability round-trip passed in every run.

The general binaries contain concurrent production changes outside Phase 3, while Phase 3 itself changes no execution path. The measurements isolate the slowdown to the different general binaries, but do not establish which unrelated concurrent change caused it. The general performance gate therefore remains unresolved rather than being attributed to URL input or dismissed as timing noise.

Two `concurrency` comparisons took 115.91 -> 117.70 and, in reverse execution order, 115.72 -> 115.89 seconds. Maximum RSS was 181,698,560 -> 188,661,760 and 180,158,464 -> 183,238,656 bytes; peak memory footprint was 192,219,136 -> 195,758,080 and 185,731,136 -> 209,979,328 bytes. The elapsed-time difference did not repeat materially. This harness has no allocator probe, so per-query peak heap is unavailable; RSS and footprint are the recorded process-memory measurements, and this remains a limitation of the common verification.

Public Hacker News network/decode/insert throughput and peak memory could not be measured: the exact statement failed during its preview GET because the dataset hostname did not resolve. No public performance result is claimed.


## Additional formats, Phase 1: five header variants

Phase 1 of `plans/additional-formats.md` added `csv_with_column_names_and_types`, both
TSV header variants, and both binary_rows header variants. The general
MergeColumns/Memory harnesses were run before and after on an Apple M2 Pro with
12 cores and 16 GiB RAM, macOS 13.4.1, using Rust 1.98.1. Release executables
were built with Cargo, then run directly and sequentially under `/usr/bin/time -l`;
no compiler or test process ran alongside the measurements.

| Measurement | Before | After |
|---|---:|---:|
| `workloads`, wall clock | 262.82 s | 233.78 s |
| `workloads`, user CPU | 269.78 s | 261.73 s |
| `workloads`, maximum RSS | 437,387,264 B | 286,851,072 B |
| `workloads`, peak memory footprint | 225,986,880 B | 238,570,112 B |
| `concurrency`, wall clock | 135.73 s | 137.36 s |
| `concurrency`, user CPU | 496.97 s | 430.13 s |
| `concurrency`, maximum RSS | 151,142,400 B | 150,831,104 B |
| `concurrency`, peak memory footprint | 178,096,000 B | 187,221,824 B |

The durability round-trip passed before and after. One-million-row peak heap was
14,403 -> 14,439 KiB for `mc_full_scan`, 41,095 -> 41,095 KiB for `mem_full_scan`,
and 175,240 -> 175,240 KiB for `mem_equi_join`. Workload elapsed time and maximum
RSS decreased. Concurrency elapsed time changed by 1.2% while user CPU decreased
and involuntary context switches rose from 1,895,555 to 2,073,459, so the small
wall-clock difference is not attributed to the header implementation. The roughly
5% process-footprint increases are recorded, but stable per-query heap and flat or
lower RSS do not show retained header input.

These harnesses do not execute the new codecs, and the shared after executable also
contains concurrent binary_column_blocks work. They are whole-tree regression checks, not isolated
codec throughput measurements. Exact ClickHouse compatibility, streaming limits,
and the real client/server checks are recorded in the Phase 1 verification record
in `plans/additional-formats.md`.


## Additional formats, Phase 6: arrow_stream and Arrow

Phase 6 added incremental Arrow IPC stream input/output, seekable Arrow IPC file
input/output, per-file physical projection, and bounded native INSERT. Measurements
used the same Apple M2 Pro with 12 cores and 16 GiB RAM, macOS 13.4.1, and Rust
1.98.1 as the baseline. Release `workloads` and `concurrency` executables were run
directly and sequentially under `/usr/bin/time -l`, outside Cargo, with no compiler
or test process running alongside them. The durability round-trip passed before
and after.

| Measurement | Before | After |
|---|---:|---:|
| `workloads`, wall clock | 226.84 s | 227.02 s |
| `workloads`, user CPU | 261.62 s | 258.98 s |
| `workloads`, maximum RSS | 265,207,808 B | 348,798,976 B |
| `workloads`, peak memory footprint | 240,323,072 B | 241,814,080 B |
| `concurrency`, wall clock | 129.19 s | 127.02 s |
| `concurrency`, user CPU | 539.50 s | 572.02 s |
| `concurrency`, maximum RSS | 192,233,472 B | 205,799,424 B |
| `concurrency`, peak memory footprint | 172,967,680 B | 135,006,400 B |

Representative one-million-row peak heaps were 14,478 -> 14,435 KiB for
`mc_full_scan`, 41,095 -> 41,095 KiB for `mem_full_scan`, and 175,240 -> 175,240 KiB
for `mem_equi_join`. Wall-clock changes were +0.1% and -1.7%, respectively. The
workload maximum-RSS increase is recorded rather than hidden: peak footprint changed
by only 0.6%, and representative live heap was stable or slightly lower. These
process-lifetime metrics include allocator retention and linked code, and the general
harnesses do not execute Arrow codecs, so they do not isolate an Arrow memory
regression. Concurrency user CPU increased while wall clock and footprint decreased;
no performance improvement or regression is attributed to Arrow from these mixed
whole-tree measurements.

The final `formatted_input` run used 100,000 rows and the median of three runs per
cell. Its maximum RSS was 118,128,640 B and peak memory footprint was 45,368,704 B.
Peak heap includes the pre-generated fixture batches and catalog allocations.

| Arrow workload | Rows/s | Peak heap, KiB |
|---|---:|---:|
| Parse arrow_stream | 2,429,885 | 20,375 |
| Parse arrow_stream, projected | 5,389,915 | 20,362 |
| INSERT arrow_stream, Memory | 2,007,797 | 29,441 |
| INSERT arrow_stream, MergeColumns | 2,201,536 | 25,325 |
| Parse Arrow file | 2,490,360 | 20,369 |
| Parse Arrow file, projected | 5,621,399 | 20,355 |
| INSERT Arrow file, Memory | 1,977,428 | 29,441 |
| INSERT Arrow file, MergeColumns | 2,215,713 | 25,325 |

These rates are decoder/integration measurements on deterministic 1,024-row IPC
batches, not a claim about every Arrow schema or external dataset. Projected parsing
is faster in this fixture; no general speedup is inferred from a single run.


## Additional formats, Phase 7: Parquet

Phase 7 added footer/schema inference, selected-column row-group input, bounded
Parquet output, and native INSERT. Measurements used the same Apple M2 Pro with
12 cores and 16 GiB RAM, macOS 13.4.1, and Rust 1.98.1. The release executables
were run directly and sequentially under `/usr/bin/time -l`, outside Cargo and
with no tests or compilation running alongside them. The durability round-trip
passed before and after.

| Measurement | Before | After |
|---|---:|---:|
| `workloads`, wall clock | 225.45 s | 221.48 s |
| `workloads`, user CPU | 261.65 s | 259.32 s |
| `workloads`, maximum RSS | 340,393,984 B | 309,936,128 B |
| `workloads`, peak memory footprint | 213,813,888 B | 247,499,584 B |
| `concurrency`, wall clock | 128.83 s | 126.28 s |
| `concurrency`, user CPU | 579.58 s | 581.65 s |
| `concurrency`, maximum RSS | 215,711,744 B | 197,918,720 B |
| `concurrency`, peak memory footprint | 180,275,520 B | 187,140,416 B |

Representative one-million-row peak heaps were 14,426 -> 14,430 KiB for
`mc_full_scan`, 41,095 -> 41,095 KiB for `mem_full_scan`, and 175,240 -> 175,240 KiB
for `mem_equi_join`. Wall clock improved by 1.8% and 2.0%, respectively. Maximum
RSS decreased, while workload peak footprint increased; process-lifetime memory
includes allocator retention and linked code. These harnesses do not execute
Parquet, so the footprint increase is recorded but not attributed to its reader.

The final `formatted_input` run used 100,000 rows and the median of three runs per
cell. Its maximum RSS was 85,721,088 B and peak memory footprint was 45,713,280 B,
compared with 93,765,632 B and 45,663,808 B before. Peak heap includes all
pre-generated fixtures and catalog allocations, including the added Parquet file;
the approximately 4.1 MiB shift applies to the other workloads too and is not
retained Parquet input.

| Parquet workload | Rows/s | Peak heap, KiB |
|---|---:|---:|
| Parse | 2,335,044 | 24,703 |
| Parse, projected | 5,756,748 | 24,599 |
| INSERT, Memory | 1,929,661 | 33,549 |
| INSERT, MergeColumns | 2,083,192 | 29,432 |

These rates use deterministic 1,024-row groups and the same three-column fixture
as Arrow. They measure the integrated decoder and INSERT path, not every Parquet
schema or external dataset. Projection is faster in this fixture; no general
speedup is inferred from a single run. Separate large-file tests vary total file
size by 4x while keeping 128-row groups and show statement-tracked retained memory
depends on batch/row-group limits rather than total file size.


## Additional formats, Phase 8: final compatibility and performance review

Phase 8 primarily changed verification, documentation, and benchmark coverage;
its final audit also corrected CSV terminal-safety metadata and `one_field_per_line` column-name
escaping. The general before column is the recorded Phase 7 after-run on the
same Apple M2 Pro with 12 cores and 16 GiB RAM, macOS 13.4.1, and Rust 1.98.1.
The Phase 8 executables were selected from Cargo's JSON `executable` result and run
directly and sequentially under `/usr/bin/time -l`, outside Cargo and with no tests
or compilation running alongside them. An earlier shell-glob selection was discarded
because it chose stale binaries; it is not included in these results. The durability
round-trip passed before and after.

| Measurement | Before | After |
|---|---:|---:|
| `workloads`, wall clock | 221.48 s | 228.42 s |
| `workloads`, user CPU | 259.32 s | 261.66 s |
| `workloads`, maximum RSS | 309,936,128 B | 431,210,496 B |
| `workloads`, peak memory footprint | 247,499,584 B | 223,988,288 B |
| `concurrency`, wall clock | 126.28 s | 126.12 s |
| `concurrency`, user CPU | 581.65 s | 551.28 s |
| `concurrency`, maximum RSS | 197,918,720 B | 208,257,024 B |
| `concurrency`, peak memory footprint | 187,140,416 B | 161,794,112 B |

Representative one-million-row peak heaps were 14,430 -> 14,415 KiB for
`mc_full_scan`, 41,095 -> 41,095 KiB for `mem_full_scan`, and 175,240 -> 175,240 KiB
for `mem_equi_join`. Wall-clock changes were +3.1% and -0.1%, respectively.
Workload maximum RSS increased by 39.1% while its footprint decreased by 9.5%;
concurrency maximum RSS increased by 5.2% while its footprint decreased by 13.5%.
These process-lifetime metrics include allocator retention and linked code, and the
concurrency harness has no allocator probe. The general harnesses do not execute
the changed output paths, and the shared after tree contains concurrent non-format
work, so the differences are recorded without attributing them to formatted input.
Representative live heap remained stable.

The final `formatted_input` run used 100,000 rows and the median of three runs per
cell. That historical run measured 21 input-enabled registry rows, including the
former TSV and MessagePack aliases. Their separate measurements remain below under
the current format names. CSV gzip, both numpy orders, and both Protobuf schema modes
are additional cells of the same formats. All projected and unprojected
Arrow/Parquet cells use the same explicit structure, so their comparison excludes
schema inference. binary_column_blocks and Arrow fixtures use 1,024-row blocks/batches, and the
Parquet fixture has 98 row groups from the same row target. Peak heap includes live
fixture/catalog allocations and the CSV buffers retained for HTTP cells; other
fixture buffers are dropped after their files are written.

| Format/workload | Parse rows/s | Parse peak KiB | Memory INSERT rows/s | Memory peak KiB | MergeColumns INSERT rows/s | MergeColumns peak KiB |
|---|---:|---:|---:|---:|---:|---:|
| csv | 1,418,161 | 2,986 | 1,235,884 | 12,226 | 1,307,984 | 8,110 |
| csv, gzip | 1,366,251 | 3,063 | 1,209,396 | 12,227 | 1,302,533 | 8,110 |
| sql_values | 426,681 | 2,983 | 413,013 | 12,227 | 402,471 | 8,110 |
| csv_with_column_names | 1,389,906 | 2,989 | 1,113,051 | 12,227 | 1,295,814 | 8,110 |
| csv_with_column_names_and_types | 1,394,055 | 2,989 | 1,204,290 | 12,227 | 1,309,749 | 8,110 |
| json_lines | 972,811 | 2,980 | 842,347 | 12,227 | 914,584 | 8,110 |
| binary_rows | 1,137,377 | 3,045 | 987,747 | 12,246 | 1,139,247 | 8,129 |
| binary_rows_with_column_names | 1,126,197 | 3,046 | 1,032,417 | 12,246 | 1,133,167 | 8,130 |
| binary_rows_with_column_names_and_types | 1,125,920 | 3,382 | 1,037,985 | 12,246 | 1,114,368 | 8,130 |
| tsv | 1,422,034 | 3,008 | 1,263,634 | 12,246 | 1,332,725 | 8,129 |
| tsv | 1,435,712 | 3,008 | 1,224,862 | 12,246 | 1,343,032 | 8,129 |
| tsv_with_column_names | 1,414,298 | 3,008 | 1,211,760 | 12,246 | 1,335,760 | 8,130 |
| tsv_with_column_names_and_types | 1,418,813 | 3,008 | 1,220,512 | 12,246 | 1,282,669 | 8,130 |
| message_pack | 1,622,605 | 3,188 | 1,252,029 | 12,246 | 1,361,612 | 8,129 |
| message_pack | 1,611,906 | 3,188 | 1,354,273 | 12,246 | 1,468,855 | 8,129 |
| regexp | 42,873 | 3,021 | 42,416 | 12,247 | 42,932 | 8,130 |
| binary_column_blocks | 1,843,036 | 3,094 | 1,451,545 | 12,247 | 1,650,153 | 8,130 |
| numpy, C order | 2,899,286 | 2,997 | 2,083,999 | 17,328 | 2,161,407 | 11,792 |
| numpy, Fortran order | 2,355,787 | 3,123 | 1,740,140 | 17,328 | 1,911,001 | 11,792 |
| arrow_stream | 2,432,133 | 3,181 | 1,917,469 | 12,246 | 2,137,519 | 8,130 |
| arrow_stream, projected | 5,617,320 | 3,167 | — | — | — | — |
| arrow_file | 2,440,465 | 3,175 | 1,920,599 | 12,246 | 2,142,016 | 8,130 |
| arrow_file, projected | 5,875,297 | 3,161 | — | — | — | — |
| parquet | 2,312,333 | 3,400 | 1,873,940 | 12,246 | 2,053,641 | 8,130 |
| parquet, projected | 5,786,451 | 3,297 | — | — | — | — |
| protobuf, generated schema | 952,067 | 3,052 | 858,960 | 12,254 | 890,842 | 8,138 |
| protobuf, external schema | 966,700 | 3,052 | 852,707 | 12,255 | 892,713 | 8,139 |

The direct formatted-input process took 50.05 seconds, with maximum RSS of
124,305,408 B and peak memory footprint of 65,930,624 B. Most workloads use the
deterministic three-column fixture; numpy uses one `array Array(Int64)` column with
two integers per row. These are integrated file-decoder and INSERT measurements,
not claims about every schema or external dataset. Projection was faster in this
fixture; no general speedup is inferred from one run.
