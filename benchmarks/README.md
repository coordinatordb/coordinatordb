# Comparative database benchmarks

This directory runs identical SQL scenarios against CoordinatorDB and ClickHouse on the same deterministic CSV data. The command builds CoordinatorDB, starts an isolated CoordinatorDB server and ClickHouse Docker container, checks result equivalence, and prints time and memory comparison tables.

Pass `--duckdb` to include a local persistent on-disk `duckdb` CLI adapter, `--postgres` to include a Dockerized PostgreSQL 17 adapter, and `--questdb` to include a Dockerized QuestDB 8.2 adapter alongside CoordinatorDB and ClickHouse; scenarios and report formatting remain shared. For `--scenario vector_search`, `--scenario hybrid_search`, `--scenario qdrant_suite`, `--scenario qdrant_hard_suite`, `--scenario qdrant_scale_suite`, and `--scenario qdrant_enterprise_suite`, pass `--qdrant` to run a comparative Dockerized Qdrant (`v1.13.6`) benchmark alongside CoordinatorDB using `ENGINE = VectorStore` (disk-backed HNSW + SQ8/BQ quantized vectors + inline Roaring payload indexes + disk-backed Tantivy BM25) over the same deterministic vectors, documents, and exact ground truth.

## Run

Requirements: Rust, npm, and a running Docker daemon.

```bash
./benchmarks/run.sh
```

The default run loads 100,000 and then 1,000,000 events into each database. Every scenario has one unmeasured validation run and five measured runs per database.

```bash
./benchmarks/run.sh --rows 100000 --runs 3
./benchmarks/run.sh --100m
./benchmarks/run.sh --100m --duckdb
./benchmarks/run.sh --100m --duckdb --postgres --questdb
./benchmarks/run.sh --scenario vector_search --qdrant --rows 100_000,1_000_000 --runs 3
./benchmarks/run.sh --scenario hybrid_search --qdrant --rows 100_000,1_000_000 --runs 3
./benchmarks/run.sh --scenario qdrant_suite --qdrant --rows 100_000 --runs 3
./benchmarks/run.sh --scenario qdrant_hard_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_scale_suite --qdrant --rows 25_000 --runs 3
./benchmarks/run.sh --scenario qdrant_enterprise_suite --qdrant --rows 10_000 --runs 3
./benchmarks/run.sh --scenario qdrant_workload_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_advanced_suite --qdrant --rows 25_000 --runs 3
./benchmarks/run.sh --scenario qdrant_stress_suite --qdrant --rows 250_000 --runs 3
./benchmarks/run.sh --scenario qdrant_recommend_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_lifecycle_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_extreme_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_nextgen_suite --qdrant --rows 5_000 --runs 3
./benchmarks/run.sh --scenario qdrant_analytics_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_highcard_suite --qdrant --rows 160_000 --runs 3
./benchmarks/run.sh --scenario qdrant_array_acl_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_map_metadata_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_text_filter_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_geo_uuid_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_json_payload_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --scenario qdrant_filter_ops_suite --qdrant --rows 50_000 --runs 3
./benchmarks/run.sh --100m --scenario group_by --runs 3
./benchmarks/run.sh --scenario join_aggregate --scenario group_by
./benchmarks/run.sh --rows 100000,1000000 --warmups 2 --runs 10 --output benchmarks/results/custom.json
```

Options:

- `--rows N[,N...]` changes the event counts (underscores such as `100_000_000` are accepted); the default is `100000,1000000`.
- `--100m` runs the 100,000,000-row preset over the seven core scenarios unless `--scenario` is passed. Cannot be combined with `--rows`.
- `--duckdb` includes a persistent on-disk local `duckdb` CLI session in the comparative run (requires `duckdb` on `PATH`).
- `--postgres` includes an isolated Dockerized PostgreSQL (`postgres:17-alpine`) container loaded via streaming `COPY` with primary-key indexes on `id`.
- `--questdb` includes an isolated Dockerized QuestDB (`questdb/questdb:8.2.3`) container loaded via chunked HTTP `/imp` CSV import and queried over `/exec`.
- `--qdrant` includes an isolated Dockerized Qdrant (`qdrant/qdrant:v1.13.6`) container in `--scenario vector_search`, `hybrid_search`, `qdrant_suite` (9 popular 128d queries: multi-tenant, numeric ranges, compound filters, negative exclusion, deep top-K, pagination, RAG grouping), `qdrant_hard_suite` (384d SQ8 & 1-bit BQ, multi-tenant, geo bounding box, and 20-round live mixed INSERT/DELETE/Query churn), `qdrant_scale_suite` (768d OpenAI/BGE-base SQ8 & 1-bit BQ embeddings + 8-client concurrent QPS benchmark), `qdrant_enterprise_suite` (1,536d OpenAI SQ8 & 1-bit BQ, `dot_product` MIPS, `l2_distance` Euclidean, and 20-round live vector+payload `UPDATE`), `qdrant_workload_suite` (keyword string filters, similarity `score_threshold` cutoff, 128d dense+BM25 hybrid RRF, filtered payload `/points/scroll`, and 6-reader+2-writer concurrent mixed R/W), `qdrant_advanced_suite` (named multi-vector table `title_vec` 128d + `image_vec` 256d, `Float32` range filters, cross-vector RRF fusion, and exact filtered `/points/count`), or `qdrant_stress_suite` (250K × 128d full selectivity curve: 0.1% tenant, 10% ACORN HNSW, 50% broad filter, and `OR`/`should` disjunction), `qdrant_recommend_suite` (50K × 128d half-precision `F16`, Qdrant Recommend `average_vector` positive/negative, `Nullable(String)` `IS NULL` + range filters, RAG ~400B chunk projection, and 10-query Batch Search), `qdrant_lifecycle_suite` (50K × 128d `BF16` BFloat16 quantization, sliding `created_ts` TTL window, 4-index compound filter, deep `LIMIT 256` reranker retrieval, 30% tombstone `DELETE` churn, and post-`OPTIMIZE TABLE FINAL` compaction), `qdrant_extreme_suite` (50K × 128d 64-value ACL `IN (...)` filter, 50-ID batch point retrieval vs `/points`, 3-way Geo BBox + Dense 128d + BM25 RRF, exact filtered facet counts vs `/facet`, and 16-client concurrent mixed QPS), `qdrant_nextgen_suite` (3,072d OpenAI `text-embedding-3-large` SQ8 & 1-bit BQ, multi-tenant 1% filter, exact brute-force vs `exact: true`, and `LIMIT 20 OFFSET 200` deep pagination), or `qdrant_analytics_suite` (50K × 128d `LIKE 'prefix%'`, `starts_with`, `NOT LIKE` exclusion, multi-range `OR` disjunction, and vector top-100 + `GROUP BY` analytics), `qdrant_highcard_suite` (160K × 128d high-cardinality >65K unsorted keys per segment: 72K `tenant_id` equality & `IN (32)`, 72K `org_key` string equality, unsorted `created_ts` range, and compound `IN (64) AND BETWEEN`), `qdrant_array_acl_suite` (50K × 128d `Array(String)` tags & `Array(Int64)` RBAC ACL groups: `array_contains`, `array_contains_any`, `array_contains_all`, `NOT array_contains`), `qdrant_map_metadata_suite` (50K × 128d dynamic `Map(String, String)` nested metadata vs Qdrant nested JSON `keyword` indexes: `meta['k'] = 'v'`, 3-way `AND`, `IN (...)`, `map_contains_key`, and `!=` exclusion), `qdrant_text_filter_suite` (50K × 128d case-insensitive `lower(col) = ...`, `lower(col) LIKE 'prefix%'`, `ends_with`, `position_case_insensitive > 0`, and RAG `argMin`/`GROUP BY doc_id` deduplication vs Qdrant `/points/query/groups`), `qdrant_geo_uuid_suite` (50K × 128d native Qdrant `uuid`, `bool`, `datetime`, and `geo_radius` payload indexes: `tenant_uuid = to_uuid(...)`, `tenant_uuid IN (16 UUIDs)`, `is_active AND NOT is_deleted`, `created_at BETWEEN ...`, and `great_circle_distance(lon, lat, q_lon, q_lat) <= 15000`), `qdrant_json_payload_suite` (50K × 128d native nested `JSON` payload filtering vs Qdrant nested JSON payload indexes: `payload.user.team.:String = ...`, `payload.user.region.:String IN (8)`, `payload.user.tier.:Int64 BETWEEN`, `payload.env.:String = 'prod' AND payload.flags.active.:Bool = true`, and 3-way compound with optional `payload.meta.vip.:String`), or `qdrant_filter_ops_suite` (50K × 128d Qdrant `geo_polygon`, `values_count`, `is_empty`, and `min_should`: `point_in_polygon`, `length(tags) >= 4`, `length(tags) BETWEEN 2 AND 3`, `is_empty(tags)`, and `(CAST(c1 AS UInt8) + ... + CAST(c4 AS UInt8)) >= 2`) using `ENGINE = VectorStore`.
- `--warmups N` changes the unmeasured validation runs; at least one always runs to check results.
- `--runs N` changes the measured repetitions; the default is five.
- `--scenario NAME` selects a scenario and may be repeated.
- `--output PATH` selects the JSON report path.
- `--profile DIR` profiles the seven core scenarios, or only scenarios selected with `--scenario`, on the isolated CoordinatorDB release server without starting a second database.
- `--profile-seconds N` sets the sampling duration per scenario; the default is 10.

Canonical CSV data is streamed directly in bounded HTTP chunks (1,000,000 rows per chunk for `events` and 250,000 rows per chunk for `wide_events`) without writing multi-gigabyte temporary CSV files to disk, and large tables not referenced by the selected scenarios are left empty.

The default scenario set also includes a 20-column projection, 100k–1M grouping keys, expressions in `WHERE` and `SELECT`, `LEFT JOIN`, a view, a derived table, and an ordered 100,000-row response. Additional scenarios cover `DISTINCT`, `HAVING`, multi-key grouping, conditional aggregates, scalar and `IN` subqueries, CTEs, window functions, `UNION ALL`, and pagination. Further scenarios measure point lookup, compound filtering, min/max and `argMin`/`argMax`, conditional aggregate combinators, exact quantiles, statistical aggregates, hourly and string-derived grouping, grouped `DISTINCT`, multi-key join grouping and sorting, and a running-total window. `--scenario NAME` selects any of them by file name.

Other scenarios cover lookups by a list of primary keys, string prefix filters, sorting by value without a `LIMIT`, top-N queries returning many columns, joins with multiple matches per key, moving averages, and duplicate removal with `UNION DISTINCT`.

The suite also measures keyset pagination (`keyset_pagination`), regular expression filtering (`regex_filter`), grouping and aggregation with null values (`nullable_group_by`), and top-N groups (`grouped_top_n`). Join and subquery scenarios include matching on two keys (`join_composite_keys`), retaining unmatched users (`left_join_unmatched`), and excluding users with `NOT IN` (`not_in_subquery`). Set intersection and difference use `intersect_users` and `except_users`. `window_lag` reads the previous event value for each user.

- `disjoint_key_ranges`, `reverse_key_limit`, `timestamp_range_filter`, `wide_arithmetic_aggregate`, and `wide_range_output` cover separate key ranges, descending key order, time filtering, arithmetic over 19 value columns, and returning all 20 columns for a range.
- `join_wide_events`, `join_grouped_events`, `join_range_condition`, `semi_join_users`, and `cross_join_thresholds` cover joins between event-sized tables, joining per-user totals, matching with an inequality, retaining rows with a match, and evaluating several thresholds per event.
- `reused_cte`, `distinct_projection`, `sorted_group_array`, `array_lambda_aggregate`, and `array_join_labels` cover two references to a CTE, distinct row pairs, sorted arrays per group, filtering array elements with a lambda, and expanding event labels into separate rows.
- `decimal_sum` and `value_histogram` cover fixed-point arithmetic and numeric buckets. `window_following_max`, `window_peer_sum`, and `window_group_ranking` cover looking ahead, summing rows with equal window keys, and ranking aggregate results.

- `bitmask_filter`, `nullable_top_n`, `weekday_hour_aggregate`, `string_split_aggregate`, and `numeric_math_aggregate` cover bit masks, top-N with null keys, weekday and hour buckets, token extraction, and numeric transformations.
- `map_value_lookup`, `array_pairwise_aggregate`, `json_field_aggregate`, `ipv4_subnet_aggregate`, and `tuple_distinct_days` cover dynamic map keys, pairwise array operations, nested JSON fields, grouped IPv4 prefixes, and distinct user-day tuples.
- `weighted_average`, `user_activity_distribution`, `tuple_in_subquery`, `full_join_key_sets`, `three_table_join`, and `anti_join_users` cover weighted means, aggregation in two stages, composite membership, and joins that combine three tables or retain unmatched keys.
- `window_ntile`, `window_partition_endpoints`, `window_average_filter`, and `union_order_limit` cover window buckets, first and last values, filtering against a partition average, and a single order and limit across two result sets.

- `fixed_string_groups`, `nullable_id_parse`, `utf8_label_lengths`, `digest_prefix_counts`, `decimal_discount_filter`, and `uuid_distinct_users` cover fixed-width grouping keys, mixed valid and invalid integer text, Unicode character counts, SHA-256 prefixes, decimal price comparisons, and distinct UUIDs.
- `array_overlap_counts`, `row_median`, `filtered_array_expansion`, `exact_vector_neighbors`, `json_optional_key`, and `grouped_metric_map` measure array intersections, sorting five readings per row, expanding selected readings, exact nearest-neighbor search, optional JSON keys, and counts by map key.
- `quarter_hour_volume`, `user_activity_span`, `peak_hourly_volume`, `distinct_state_rollup`, `daily_event_pivot`, and `user_active_hours` measure 15-minute totals, elapsed days per user, each day's busiest hour by count, merging per-day distinct-user states, daily totals by event type, and sets of active hours.
- `string_key_join`, `adjacent_event_join`, `user_peak_events`, `users_above_region_average`, `scalar_value_band`, and `missing_event_pairs` cover joins by name or adjacent ID, matching events to each user's maximum value, comparing users with their regional average, filtering between two scalar quantiles, and set difference on user and event type.
- `daily_top_events`, `daily_volume_change`, `centered_value_spread`, `group_percentile_filter`, `user_event_gaps`, and `range_window_density` cover daily top-three events, changes in daily counts, five-row spreads, percentile filtering, time between consecutive user events, and per-user counts in a trailing seven-day window.

For two-table lookups, `named_user_history` reads one user's events by name, and `event_reading_page` fetches readings for a range of event IDs. `regional_high_value_users` counts distinct users with a value of at least 990 per region. `latest_event_by_region` finds the most recent event time per region.

`daily_high_value_regions` joins events to users and counts regions represented by high-value events each day. `event_types_with_high_readings` joins events to readings, then counts events and averages their values by type when the seventh reading is at least 900.

### Simple single-table scenarios

Use `--scenario name_contains_digits` for a substring search or `--scenario latest_events` for the 100 most recent events. Each scenario below uses one table.

| Query | Scenario names |
| --- | --- |
| Look up an exact name or event type, include event types, or exclude regions | `user_name_lookup`, `event_type_count`, `event_type_list`, `region_exclusion` |
| Search by prefix, suffix, substring, match position, or mixed case | `name_prefix_page`, `event_suffix_count`, `name_contains_digits`, `name_match_position`, `case_insensitive_search` |
| Match a single-character wildcard, exclude a pattern, or search for absent text | `name_single_wildcard`, `name_exclude_pattern`, `text_search_miss` |
| Combine text conditions or filter by both text and value | `name_region_suffix`, `region_name_search`, `event_prefix_or_suffix`, `event_type_value_filter` |
| Count name lengths, scan an alphabetical range, find first and last names, or list regions | `name_length_counts`, `name_lexical_range`, `region_name_bounds`, `distinct_regions` |
| Find an exact numeric value, apply thresholds, or compare columns | `exact_value_lookup`, `value_threshold_count`, `value_band_count`, `value_extremes`, `metric_comparison`, `two_metric_filter` |
| Sample every hundredth ID, select specific users, or count all rows | `periodic_id_sample`, `user_id_list`, `user_id_range`, `row_count` |
| Filter by calendar day, weekend, or working hours | `calendar_day_filter`, `weekend_events`, `working_hour_events` |
| Find time bounds, list recent events, or find each user's first event | `event_time_bounds`, `latest_events`, `first_user_event` |
| Count users by region, count distinct values, average columns, or count distinct users by hour | `region_user_counts`, `distinct_value_count`, `mean_column_readings`, `hourly_distinct_users` |
| Look up a missing event ID, an exact timestamp, or a full row by ID | `missing_event_id`, `event_timestamp_lookup`, `wide_event_lookup` |
| List one user's latest events or count a single event type in an ID range | `user_event_page`, `event_type_key_range` |
| Count events by minute of the hour, at second zero, or from 22:00 to before 06:00 | `minute_event_counts`, `minute_boundary_count`, `overnight_event_count` |
| Find time bounds by event type, daily peak values, or active days per user | `event_type_time_bounds`, `daily_peak_value`, `user_active_day_counts` |
| Sum one reading, average the absolute gap between two readings, count readings between two columns, or rank rows by the larger of two readings | `last_reading_total`, `mean_reading_gap`, `reading_between_columns`, `top_paired_readings` |
| List names alphabetically within one region, look up several names, or find the longest names | `region_name_page`, `user_name_list`, `longest_user_names` |
| Count events in low, medium, and high value bands, or find the share of high values per event type | `event_value_bands`, `high_value_share_by_type` |
| Find the event before a timestamp, find a user's next event, get the first and last IDs in a key range, or page through one event type | `previous_event_by_time`, `next_user_event`, `key_range_endpoints`, `event_type_offset_page` |
| Count daily active users, find each user's earliest event type, or count event types per user | `daily_active_users`, `first_event_type_by_user`, `event_types_per_user` |
| Measure the daily value spread, select event types with mean value above 500, or sum weekend values by type | `daily_value_spread`, `high_average_event_types`, `weekend_value_by_type` |
| Find reading bounds, count increasing triples, or count high readings in three columns | `reading_ranges`, `increasing_readings`, `high_reading_counts` |
| Rank rows by a three-column mean or read selected columns for a list of IDs | `top_mean_readings`, `sparse_reading_lookup` |
| Find ID bounds or count short names by region | `region_id_bounds`, `short_names_by_region` |
| Find the nearest user IDs, list distinct name lengths by region, or format labels for an ID range | `nearest_user_ids`, `region_name_lengths`, `formatted_user_labels` |
| Find the ten busiest minutes or return days containing all 32 generated event types | `busiest_minutes`, `days_with_all_event_types` |
| Find each day's exact median or identify its peak event, choosing the largest ID on a tie | `daily_median_value`, `daily_peak_event` |
| Cap values before summing, find the 20 values closest to 500, or request zero rows | `capped_value_total`, `values_near_target`, `empty_projection` |
| Count rows with at least two high readings or with the first two readings on opposite sides of 500 | `majority_high_readings`, `readings_across_threshold` |
| Average the last reading by first-reading bucket, sum reading products, or find rows with the lowest of three readings | `reading_bucket_averages`, `reading_product_total`, `lowest_reading_page` |
| Count names by first digit or compare the numeric suffix of each name with its user ID | `leading_digit_counts`, `parsed_user_id_matches` |
| Page by region and ID or find regions with user names at least ten bytes long | `region_cursor_page`, `regions_with_long_names` |
| Find daily opening and closing values, count active users in Monday-based weeks, or measure the weekend share of each hour's events | `daily_open_close_values`, `weekly_active_users`, `hourly_weekend_share` |
| Measure value deviation by event type or sum values in consecutive blocks of 1,000 event IDs | `event_type_value_deviation`, `event_totals_by_id_block` |
| Page by whole value and ID, count specific user/type pairs, or rank users with repeated high values | `value_cursor_page`, `selected_user_event_pairs`, `repeat_high_value_users` |
| Bucket the gap between the largest and smallest of three readings, compute a root mean square, or average a ratio over nonzero denominators | `reading_span_histogram`, `reading_root_mean_square`, `mean_reading_ratio` |
| Count which reading column leads or list IDs with a low first reading and a high tenth reading | `leading_reading_counts`, `opposing_readings_page` |
| Count distinct name suffixes per region, collect the first three names alphabetically per region, or page backward from a name | `region_name_suffix_diversity`, `first_names_by_region`, `names_before_cursor` |
| Count users active in both of the first two weeks of January 2024 or group users by their first observed day | `returning_week_two_users`, `first_seen_users_by_day` |
| Find the 20 users inactive longest as of January 31, 2024, or the 20 who waited longest for their first event valued at 900 or more | `longest_inactive_users`, `first_high_value_delay` |
| Count events per overnight shift from 22:00 until 06:00, find each type's busiest day, or accumulate daily event counts | `overnight_shift_counts`, `busiest_day_by_type`, `cumulative_daily_events` |
| Measure the interquartile range per event type or the largest event's share of each user's total value | `type_interquartile_ranges`, `user_peak_value_share` |
| Count set bits in event IDs, rank whole-value buckets by frequency, or list users with both selected event types | `id_bit_counts`, `common_value_buckets`, `users_with_both_event_types` |
| Count palindromic IDs, sort user names from the last character, or page through zero-padded user codes | `palindromic_user_ids`, `suffix_sorted_names`, `padded_user_codes` |
| Find each region's shortest name or count users whose combined region/name starts with a given prefix | `shortest_name_by_region`, `region_directory_prefix` |
| Find the position of the first high reading or count the different value bands in a row | `first_high_reading_position`, `distinct_reading_bands` |
| Measure deviation from the midpoint of two readings, average fallback readings, or count pairs in the same band | `reading_midpoint_error`, `reading_fallback_average`, `reading_band_agreement` |

### Event lookups, readings, and reports

| Query | Scenario names |
| --- | --- |
| Read recent events for three users, skip excluded event IDs, or resume after a timestamp and ID | `recent_events_for_users`, `page_with_excluded_keys`, `timestamp_cursor_page` |
| Sort a key range by label and descending time, or aggregate a range through the event view | `recent_events_by_label`, `view_user_totals` |
| Compare morning and afternoon counts, find each day's quietest active hour, or count active weekdays per user for values of at least 800 | `half_day_balance`, `quietest_active_hour`, `active_weekdays_per_user` |
| Measure the time between a day's first and last events or count events over the trailing three calendar days | `daily_event_span_seconds`, `rolling_three_day_events` |
| Sum the excess over 900 per type, or sum distinct whole-value buckets per day | `excess_value_by_type`, `daily_distinct_bucket_sum` |
| Count users in 50-unit value bands, measure mean distance from 500 per type, or count minutes with exactly one event of a given type | `value_band_user_counts`, `mean_distance_from_target`, `single_event_minutes` |
| Page through two regions by name, count names with matching first and last ID digits, or measure encoded name sizes per region | `two_region_name_page`, `matching_edge_digits`, `encoded_name_sizes` |
| Find the names on either side of a key or look up a hex-encoded name | `names_bracketing_key`, `hex_name_lookup` |
| Measure covariance between two readings, count middle readings outside the endpoint range, or average their relative position within that scale | `reading_pair_covariance`, `readings_outside_envelope`, `relative_reading_position` |
| Find peak readings per block of IDs or count which of two readings is closer to the first | `block_reading_peaks`, `closest_reading_counts` |
| Count rows with all readings in a band, average the sum of the two highest readings, or count downward steps per row | `all_readings_in_band`, `strongest_two_readings`, `falling_reading_steps` |
| Select a reading by a rotating array index or filter on an alarm key in a map | `rotating_reading_total`, `reading_alarm_key` |
| Extract JSON labels for grouping, count fields in JSON objects, or filter on a numeric JSON field | `json_label_counts`, `json_field_counts`, `json_high_readings` |
| Count users by the code in their region label or sum numeric IDs extracted from names per region | `region_code_counts`, `regional_parsed_id_sums` |
| Count events by region and day, or find the user responsible for each region's last event | `regional_daily_volume`, `regional_last_user` |
| Count users with no recent high-value events, page through users active on a given day, or average the gap between joined event values and readings by day | `users_without_recent_alerts`, `active_user_directory_page`, `daily_joined_reading_gap` |
| Count transitions between consecutive event types within each user's history | `event_type_transitions` |
| Count users with one event and users with multiple events each day | `daily_user_frequency` |
| Count pairs of first and tenth readings in 100-unit buckets | `reading_pair_histogram` |
| Count each day's users who were also active on the next calendar day | `next_day_returning_users` |
| Find the region with the most events each day, choosing the alphabetically last region on a tie | `busiest_region_by_day` |
| Expand three reading columns into rows and find the exact 95th percentile for each channel | `reading_channel_p95` |
| Find the largest drop from a previous peak for each event type | `event_type_drawdown` |
| Count shared users for each pair of event types that have users in common | `event_type_audience_overlap` |
| Find the exact median absolute deviation of event values for each day | `daily_median_absolute_deviation` |
| Find the top-5 highest-value events per event type, the 3 latest events for each of 500 users, distinct `(day, value)` counts per day, or the top-3 highest-value events per region after joining users | `top_events_per_type`, `latest_events_per_user_top3`, `daily_distinct_value_pairs`, `top_value_events_per_region` |
| Find the top-5 filtered high-value events per day, filtered event-type audience overlap, or `(user_id, event_type)` tuple `NOT IN` exclusion across half-month windows | `top_value_events_per_day_filtered`, `filtered_audience_overlap`, `tuple_not_in_high_value_pairs` |
| Compute `RANGE CURRENT ROW` peer averages by `(event_type, user_id)`, 10-bucket presorted `ntile` by day, or joined `(region, user_id)` peer range sums | `peer_avg_by_type_user`, `ntile_by_day_ordered`, `peer_sum_by_region_user` |
| Aggregate inequality `<=` joins with prefix sums, running-minimum rally gaps per event type, or alternating `+/-` 8-column wide sums | `join_range_le_sum`, `event_type_running_min_gap`, `wide_net_change_aggregate` |
| Aggregate split-side computed date/dimension joins (`count`/`sum`/`avg` across event day + user region in both join orders) and daily joined wide-column spreads | `regional_daily_value_stats`, `users_first_daily_region_stats`, `daily_wide_value_spread` |
| Compute partitioned window percentiles and rankings (`dense_rank`, `percent_rank` by day/type) and sliding forward-frame extrema | `dense_rank_top_values_by_type`, `daily_value_percent_rank_tail`, `window_following_min_by_type` |
| Compute 3-day and 7-day distinct-user retention via date-shifted CTE self-joins | `three_day_retention_counts`, `weekly_returning_users` |
| Count root JSON array and nested object members without materializing a DOM tree | `json_array_length_counts`, `json_nested_object_lengths` |
| Compute parallel ordered-merge `argMin`/`argMax` open/close and daily peak user aggregates | `event_type_open_close_values`, `daily_peak_user_value` |
| Compute ungrouped filtered UUID `uniqExact`, daily `uniqExactState`/`uniqExactMerge` rollups, parallel grouped tuple-`IN` filters, pushed-down `DISTINCT` tuple-`NOT IN` counts, and exact `(user_id, event_type)` pair counts | `uuid_distinct_high_value_users`, `daily_distinct_state_rollup`, `tuple_in_high_value_by_type`, `distinct_pairs_not_in_by_type`, `uniq_exact_user_event_pairs` |
| Compute vectorized `bitCount` grouped aggregates and ordered parallel `DirectJoinAggregate` `argMin`/`argMax` over build-side strings | `user_id_bit_counts`, `regional_first_and_last_user` |
| Compute outer `LEFT JOIN` and `RIGHT JOIN` dimension-table aggregates via build-preserving parallel `DirectJoinAggregate` | `left_join_region_value_bounds`, `right_join_region_totals` |
| Compute binary string-key `INNER JOIN` (including `SplitMixed` daily groups) and flipped `LEFT JOIN` aggregates via `DirectJoinAggregate` | `string_key_join_daily`, `string_key_left_join` |

### Exact distinct counts and text searches

- Compare `distinct_value_count` with `distinct_whole_values` (at most 1,000 distinct values after rounding down), `distinct_event_ids` (one unique integer per row), `distinct_filtered_values` (one event type), and `distinct_values_by_type` (a separate count for each type).
- Compare `event_suffix_count` with `rare_event_suffix` and `missing_event_suffix`. Of the 32 event labels, three end in `7`, one ends in `27`, and none end in `37`. For the same suffix `7`, `suffix_like_count` uses `LIKE` and `suffix_value_total` sums the matching values.
- Compare `text_search_miss` with `substring_position_miss` to search for the same absent text (`error`) using `LIKE` and `position`. `single_character_miss` searches for one absent character. `partial_substring_miss` searches for `evens`, which matches no rows. Changing the last character to form `event` in `common_substring_count` matches every row.

### Grouping, set operations, and filters

| Baseline | Related scenarios |
| --- | --- |
| `fixed_string_groups` | `event_code_counts` groups the original string. `padded_event_code_counts` groups a 16-byte key. Both return the baseline counts. `daily_fixed_code_counts` adds the event date to the original 8-byte key. |
| `missing_event_pairs` | `missing_pair_count` counts all missing pairs in one row. `missing_user_count` applies the same difference using only the user ID. `common_event_pairs` counts the pairs present on both sides, grouped by event type. All four use the same input filters. |
| `user_activity_span` | `user_timestamp_bounds` returns each user's first and last timestamp. `average_user_span` averages the spans. `user_date_span` reproduces the baseline distribution by converting timestamps to dates before computing each user's bounds. |
| `weekend_events` | `weekend_range_count` counts the same weekend events with a range predicate. `sunday_event_count` selects one day. `weekday_event_counts` returns a separate count for each day of the week. |
| `value_extremes` | `value_tail_counts` counts low and high values separately in one scan. `value_tails_union` combines counts from two scans. `value_tail_total` sums the selected values. All four use the same cutoffs. |

### Text search, distinct keys, and JSON

| Baseline | Related scenarios |
| --- | --- |
| `distinct_regions` | `unsorted_distinct_regions` drops the final sort. `grouped_region_list` returns the same sorted regions with `GROUP BY`. `distinct_event_types` lists labels from the events table, which grows with the selected row count. |
| `case_insensitive_search` | `case_sensitive_event_search` and `lowercase_event_search` find the same events in the generated lowercase labels. The latter calls `lower` on the column. `case_insensitive_search_miss` searches for an absent substring of the same length. |
| `uuid_distinct_users` | `distinct_numeric_user_ids` counts the original integer IDs. `distinct_uuid_text` counts their formatted strings. Both return the same count as the UUID baseline. `distinct_uuids_by_type` counts UUIDs separately for each event type. |
| `json_optional_key` | `json_key_count` counts across all event types. `json_positive_user_count` extracts the numeric field and checks for a positive ID, which gives the same per-type counts on this dataset. `json_missing_key_count` looks for a key absent from every payload. |
| `utf8_label_lengths` | `label_byte_lengths` groups the same labels by byte length. `ascii_label_lengths` replaces `é` with `e`, keeping the character counts identical. `utf8_label_length_sum` totals character lengths across all rows. |

### User filters, discounts, and grouped event counts

| Baseline | Related scenarios |
| --- | --- |
| `name_region_suffix` | `matching_final_digits` compares the last character of each column for equality. `two_digit_region_suffix` searches for the region's last two digits. `region_suffix_counts` groups the original matches by region. |
| `user_id_list` | `listed_user_event_count` returns one total for the four users. `user_id_disjunction` uses four equality checks joined by `OR` to return the same per-user counts. `sixteen_user_groups` expands the list to 16 IDs. |
| `decimal_discount_filter` | `discount_threshold_counts` returns only the qualifying counts by event type. `discount_cents_filter` computes the same counts and prices in integer cents. `discount_total` returns a single count and total price across event types. |
| `peak_hourly_volume` | `calendar_hour_counts` returns the hourly counts used to find each day's peak. `peak_hour_bucket` groups by hour-start timestamp to find the same daily peaks. `overall_peak_hour` returns the highest hourly count across all days. |
| `join_multi_key_group_by` | `joined_region_totals` groups by region alone. `joined_region_type_counts` keeps both grouping keys and computes only the count. `event_filtered_join_groups` applies the same ID filter on the events side of the inner join. |

### Distinct values, pair matching, and rare text matches

| Baseline | Related scenarios |
| --- | --- |
| `distinct_values_by_type` | `distinct_value_pairs_by_type` counts distinct (type, value) pairs to produce the same per-type counts. `distinct_whole_values_by_type` rounds values down before counting. `distinct_values_by_day` groups raw values by calendar day. |
| `distinct_value_count` | `grouped_value_count` counts one row per distinct value. `merged_distinct_value_count` merges exact counts using aggregate states from each event type. `distinct_float32_values` converts each input to 32-bit floating point before counting. |
| `distinct_uuids_by_type` | `distinct_uuid_text_by_type` counts the formatted IDs as strings. `deduplicated_uuids_by_type` removes duplicate (type, user ID) pairs before constructing UUIDs. Both preserve the per-type counts. `daily_distinct_uuids` counts users per day. |
| `common_event_pairs` and `missing_pair_count` | `common_pair_count` returns the size of the intersection. `reversed_pair_intersection` swaps the two inputs. `common_pairs_semi_join` and `missing_pairs_anti_join` match the same two columns and count each qualifying pair once. |
| `case_insensitive_search_miss` | `case_sensitive_partial_miss` searches lowercase labels for `t_9`. `lowercase_partial_miss` also lowercases the column during the scan. Both return zero. `case_insensitive_rare_match` changes the last character of the baseline search to match two of the 32 labels. |

### Event labels, activity dates, and count maps

| Baseline | Related scenarios |
| --- | --- |
| `missing_event_suffix` | `missing_suffix_like` uses a suffix pattern and `missing_suffix_right` compares the last two characters with `37`. `missing_event_label` checks the whole label for equality. All three return zero matches on the generated labels. |
| `distinct_event_types` | `unsorted_distinct_event_types` lists the labels without ordering them. `grouped_event_type_list` produces the same sorted list using `GROUP BY`. `limited_event_type_list` requests the first eight distinct labels in alphabetical order. |
| `daily_fixed_code_counts` | `daily_event_type_counts` uses the original string keys and `daily_padded_code_counts` uses 16-byte keys. Both return the same daily counts as the 8-byte baseline. `daily_code_group_total` returns the number of distinct (day, code) groups. |
| `user_date_span` | `user_date_bounds` returns each user's first and last dates. `distinct_day_spans` removes duplicate user-day pairs before computing the original span distribution. `date_subtraction_spans` computes the same spans by subtracting dates. |
| `grouped_metric_map` | `event_type_count_map` builds one count map for the entire table. `hourly_event_type_map` builds one per hour of the day. `precounted_event_type_map` counts rows by day and type before constructing the same daily maps as the baseline. |

### Exact count comparisons and search controls

Each pair below counts across all events in the first scenario and separately for each event type in the second. Compare the counts and timings with `distinct_value_count` and `distinct_values_by_type`.

| Input to the exact count | All events | By event type |
| --- | --- | --- |
| Floating-point keys in ten buckets of width 100 | `distinct_ten_buckets` | `distinct_ten_buckets_by_type` |
| Floating-point keys in up to 100,000 buckets of width 0.01 | `distinct_hundredths` | `distinct_hundredths_by_type` |
| Original values expressed in thousandths as whole-valued `Float64` keys | `distinct_scaled_values` | `distinct_scaled_values_by_type` |
| Identical thousandths converted to `UInt32` after rounding | `distinct_uint32_values` | `distinct_uint32_values_by_type` |
| Exact sets of original values accumulated per day and event type, then merged | `merged_daily_value_states` | `merged_daily_values_by_type` |

- `common_pairs_tuple_in` and `missing_pairs_tuple_not_in` check membership of distinct (user ID, event type) pairs using both columns. Compare them with `common_event_pairs` and `missing_pair_count`, respectively. `deduplicated_pair_intersection` explicitly removes duplicates on both sides of the original intersection.
- `case_insensitive_full_label` finds one of the 32 event labels with the eight-character search text `EVENT_07`. `case_insensitive_first_char_miss` and `case_insensitive_last_char_miss` replace the first or last character with `X`. Both searches return zero matches and use the same function as `case_insensitive_search_miss`.

### Group sizes, set overlap, and repeated labels

- `distinct_values_balanced_groups` and `distinct_values_skewed_groups` count distinct values in two groups. Only the event-label cutoff changes. The first assigns 16 labels to each group, and the second assigns 31 labels to one group and one label to the other.
- `distinct_values_per_user_total` sums the exact counts for individual users. `distinct_user_value_tuples` counts the same (user ID, value) pairs in one exact set.
- `repeated_distinct_values` and `repeated_distinct_values_by_type` read the events table twice with `UNION ALL`. They preserve the results of `distinct_value_count` and `distinct_values_by_type` while doubling the number of input rows.

The following variants of `common_event_pairs` and `missing_pair_count` count distinct (user ID, event type) pairs. On both default scales, each side contains 4,000 users and 8,000 distinct pairs. The left side always selects user IDs 1 through 4,000.

| Right-side user IDs | Intersection scenario | Difference scenario | Common pairs | Left-only pairs |
| --- | --- | --- | ---: | ---: |
| 2 to 4,001 | `pair_intersection_near_total` | `pair_difference_near_total` | 7,998 | 2 |
| 2,001 to 6,000 | `pair_intersection_half` | `pair_difference_half` | 4,000 | 4,000 |
| 4,001 to 8,000 | `pair_intersection_disjoint` | `pair_difference_disjoint` | 0 | 8,000 |

- `suffix_from_type_totals`, `insensitive_hits_from_type_totals`, and `insensitive_misses_from_type_totals` group events by label before applying the predicates from `event_suffix_count`, `case_insensitive_search`, and `case_insensitive_search_miss`. They sum the counts of matching labels.
- `suffix_event_type_list` selects the three generated labels ending in `7` with an explicit `IN` list. Its count matches `event_suffix_count` on this dataset.

### CPU profiles

On macOS, `./benchmarks/run.sh --profile benchmarks/results/cpu --rows 1000000 --profile-seconds 10` samples the release server with `sample` at a 10 ms interval while repeating each of the seven core scenarios. Add `--scenario NAME` to profile only the selected scenarios. Profiling runs separately from measured benchmark attempts and does not poll query memory. It writes `manifest.json` and `cpu/<scenario>.sample.txt.gz`. A query or sampler failure, an empty profile, or an unsupported operating system makes the command fail instead of publishing a partial successful profile.

The command uses unique temporary directories, ports, a Docker container, and a Docker volume. It does not touch the repository's `data/` directory or existing database services. Normal completion, errors, and interruption trigger cleanup. Reports remain in `benchmarks/results/`.

## Measurements

Each table shows the scenario name and its complete single-line SQL query, followed by median and `[min-max]` values:

- **Time, ms**: sending the SQL over loopback HTTP, server execution, and reading the complete json_lines response. Process startup, data generation, loading, JSON normalization, and table rendering are excluded.
- **Memory, MiB**: the maximum tracked per-query memory observed by polling `system.running_queries` in CoordinatorDB or `system.processes` in ClickHouse. It is not process RSS and does not include stored table data or every allocator allocation.
- **Time ratio**: median CoordinatorDB time divided by the other database's median time. Values below `1.00x` mean CoordinatorDB was faster.

Memory polling observes live queries, so it can miss a short query or its actual peak. `N/A` means no sample observed that execution; zero is a real observed value. The polling query also adds a small amount of server work. Compare memory values with this limitation in mind. Every timing run uses the same transport and monitoring approach for both databases.

Database order reverses on alternating repetitions. Results must be equivalent: order matters only for scenarios marked `ordered: true`; other rows are compared as multisets. Integer and `Decimal` columns are compared exactly without floating-point conversion, while floating-point columns (`Float16`/`BFloat16`/`Float32`/`Float64`) use a relative tolerance of `1e-9`. A query error or mismatch produces a nonzero exit status. Independent scenarios still run, but no performance ratio is reported for the failed comparison.

The JSON report contains all measured attempts, observed-memory availability, optional observed peak thread counts, configuration, database versions, container image, operating system, architecture, and Rust compiler version.

## Layout and extension

- `scenarios/*.sql`: shared logical queries. The first line is `-- ordered: true` or `-- ordered: false`.
- `coordinator/`: CoordinatorDB lifecycle, DDL, loading, and memory-query implementation.
- `clickhouse/`: ClickHouse Docker lifecycle, DDL, loading, and memory-query implementation.
- `duckdb/`: Persistent local DuckDB CLI lifecycle, DDL, and chunked CSV loader.
- `postgres/`: PostgreSQL Docker lifecycle, streaming `COPY` loader, and persistent `psql` session.
- `questdb/`: QuestDB Docker lifecycle, HTTP multipart CSV `/imp` loader, and `/exec` SQL adapter.
- `qdrant/`: Qdrant Docker lifecycle, columnar batch uploader, and dense/BM25/RRF query adapter for `vector_search` and `hybrid_search`.
- `runner/`: transport, deterministic data generation, execution, statistics, cleanup, and reports.

To add a database, create its directory, implement `Database` from `runner/model.rs`, and register the adapter in the `databases` vector in `runner/main.rs`. Database-specific DDL belongs in the adapter; measured SELECT SQL remains in the shared scenario files.

## Vector search

`./benchmarks/run.sh --scenario vector_search --runs 5` runs the CoordinatorDB-only ANN suite (`ENGINE = ColumnStore`) without Docker; pass `--qdrant` to include a Dockerized Qdrant baseline and run CoordinatorDB with `ENGINE = MemoryStore` over the same collections, vectors, filters, and exact ground truth. It creates multiple parts and HNSW blocks, a merged single-block control, clustered and scattered candidates, and two filtered cases that exercise automatic post-filter and selective prefilter. Vectors use centered deterministic pseudo-random values; clustered vectors add bounded per-row offsets around their cluster centers, avoiding duplicate-distance artifacts. Four fixed reference queries per case are compared with exact prefilter ground truth cached independently for every predicate. Every attempt must return the exact expected cardinality, separately from its recall score. Cold measurements use a fresh isolated server process over the same prepared files for every attempt; warm measurements reuse a prepared process after validation runs.

The table and JSON report separate `max_workers = 1, 2, 4` and cold/warm cache. They record the selected strategy, recall@16, p50/p95/p99 latency, single-client queries per second, observed query memory, process RSS, candidate and exact rescore counts, rows after filtering, final materialization granules, and adaptive search rounds. Data loading, index construction, ground-truth queries, process startup, and EXPLAIN diagnostics are excluded from measured query time. Baseline, parallel-search, and row-candidate revisions should be compared at equal recall; the single-block case is a control and is not expected to scale with workers.

## Full-text and hybrid search

`./benchmarks/run.sh --scenario hybrid_search --runs 5` runs the CoordinatorDB-only full-text and reciprocal-rank fusion suite (`ENGINE = ColumnStore`) without Docker; pass `--qdrant` to include a Dockerized Qdrant baseline (dense cosine vectors, IDF-weighted BM25 sparse vectors, payload indexes, and native `fusion: "rrf"`) and run CoordinatorDB with `ENGINE = MemoryStore`. Eight independently indexed parts contain identical deterministic documents, metadata, and eight-dimensional vectors. The scenarios cover common, Boolean, rare, and phrase BM25 queries, selective metadata post-filters, and hybrid RRF with and without the same post-filter.

Each case has four fixed queries and separate cold-process and warm-process measurements with `max_workers = 4`. A cold measurement restarts the server over the same prepared files without rebuilding indexes; it does not purge operating-system caches. Text results must exactly match a sequential reference. Hybrid results use an exact-vector prefilter reference and report recall@16; measured hybrid branches use the default adaptive vector strategy without a manual fetch multiplier. The table and JSON report include result validity, p50/p95/p99 latency, QPS, observed query memory, process RSS, candidate counts, rows after post-filter, and materialization granules. For text, validity means an exact ordered match with the reference; for hybrid search, it means the expected result cardinality, while recall separately measures quality. EXPLAIN validation ensures that every text branch uses its full-text index and every hybrid branch uses both indexes and reciprocal-rank fusion.
