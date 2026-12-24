/*!
 * End-to-end SQL integration tests for MergeColumns dense string, numeric, null-map, and
 * ZSTD-dictionary codecs, PREWHERE pushdowns, mutations, TTL RECOMPRESS, DETACH/ATTACH,
 * and disk recovery.
 */

use coordinator_engine::Engine;
use coordinator_types::{ErrorCode, Value};

fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|err| panic!("SQL failed:\n{sql}\nerror: {err}"));
}

fn format_val(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Int64(n) => n.to_string(),
        Value::UInt64(n) => n.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::String(s) => String::from_utf8_lossy(s).into_owned(),
        other => format!("{other:?}"),
    }
}

fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<String> {
    let result = db
        .query(sql)
        .unwrap_or_else(|err| panic!("SQL failed:\n{sql}\nerror: {err}"));
    result
        .rows
        .into_iter()
        .map(|row| row.iter().map(format_val).collect::<Vec<_>>().join("|"))
        .collect()
}

#[test]
fn explicit_column_codecs_and_validation_across_all_types() {
    let mut db = coordinator_engine::open_in_memory().unwrap();

    // Reject invalid CODEC definitions at CREATE TABLE time.
    for (sql, expected) in [
        (
            "CREATE TABLE bad1(a Int64 CODEC(ALP)) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::InvalidDefinition,
        ),
        (
            "CREATE TABLE bad2(a UInt64 CODEC(FSST)) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::InvalidDefinition,
        ),
        (
            "CREATE TABLE bad3(a String CODEC(ALP)) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::InvalidDefinition,
        ),
        (
            "CREATE TABLE bad4(a String CODEC(ZSTD_DICT(23))) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::InvalidDefinition,
        ),
        (
            "CREATE TABLE bad5(a String CODEC(UNKNOWN_CODEC)) ENGINE = MergeColumns ORDER BY a",
            ErrorCode::UnsupportedFeature,
        ),
    ] {
        let err = db.execute(sql).unwrap_err();
        assert_eq!(err.error_code(), expected, "SQL: {sql} -> {err}");
    }

    // Valid explicit codecs on String, Nullable(String), Float32, Float64, Int64, UInt64, DateTime64, Bool.
    run(
        &mut db,
        "CREATE TABLE all_codecs(
            id UInt64 CODEC(DELTA, BITPACK),
            s_dict String CODEC(DICT),
            s_dict_lz4 String CODEC(DICT, LZ4),
            s_fsst String CODEC(FSST),
            s_fsst_zstd String CODEC(FSST, ZSTD(3)),
            s_dict_fsst String CODEC(DICT, FSST),
            ns_fsst Nullable(String) CODEC(FSST, NONE),
            f32 Float32 CODEC(ALP),
            f64 Float64 CODEC(ALP, LZ4),
            i64_rle Int64 CODEC(RLE),
            i64_bp Int64 CODEC(BITPACK, ZSTD(1)),
            ts DateTime64(3) CODEC(DELTA, BITPACK, LZ4),
            flag Bool CODEC(RLE)
        ) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 128",
    );

    let mut insert = String::from("INSERT INTO all_codecs VALUES ");
    for i in 0..512u64 {
        if i > 0 {
            insert.push(',');
        }
        let cat = match i % 5 {
            0 => "alpha",
            1 => "beta",
            2 => "gamma",
            3 => "delta",
            _ => "epsilon",
        };
        let url = format!("https://cdn.example.org/assets/2026/item_{i:05}.json");
        let ns = if i % 9 == 0 {
            "NULL".to_string()
        } else {
            format!("'https://opt.example.org/p/{i:04}'")
        };
        let rle_val = (i / 64) as i64 * 100;
        let flag = if i < 256 { "false" } else { "true" };
        let f32_v = format!("{:.2}", (i as f32) * 0.25);
        let f64_v = format!("{:.4}", (i as f64) * 0.125 + 10.0);
        insert.push_str(&format!(
            "({i}, '{cat}', '{cat}_v2', '{url}', '{url}', '{url}', {ns}, {f32_v}, {f64_v}, {rle_val}, {}, {}, {flag})",
            (i as i64) * 7 - 500,
            1_700_000_000_000i64 + (i as i64) * 1000
        ));
    }
    run(&mut db, &insert);

    assert_eq!(rows(&mut db, "SELECT count() FROM all_codecs"), ["512"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT id, s_dict, s_fsst, ns_fsst, i64_rle, flag FROM all_codecs WHERE id IN (0, 9, 255, 256, 511) ORDER BY id"
        ),
        [
            "0|alpha|https://cdn.example.org/assets/2026/item_00000.json|NULL|0|0",
            "9|epsilon|https://cdn.example.org/assets/2026/item_00009.json|NULL|0|0",
            "255|alpha|https://cdn.example.org/assets/2026/item_00255.json|https://opt.example.org/p/0255|300|0",
            "256|beta|https://cdn.example.org/assets/2026/item_00256.json|https://opt.example.org/p/0256|400|1",
            "511|beta|https://cdn.example.org/assets/2026/item_00511.json|https://opt.example.org/p/0511|700|1",
        ]
    );
}

#[test]
fn prewhere_pushdowns_match_uncompressed_baseline_with_deletes_and_nulls() {
    let mut db = coordinator_engine::open_in_memory().unwrap();

    // Baseline table: CODEC(NONE) everywhere (no RLE / Dict / FSST encoded pushdown).
    run(
        &mut db,
        "CREATE TABLE baseline(
            id UInt64 CODEC(NONE),
            cat String CODEC(NONE),
            url String CODEC(NONE),
            grp Int64 CODEC(NONE),
            opt_cat Nullable(String) CODEC(NONE),
            opt_all_nonnull Nullable(Int64) CODEC(NONE),
            opt_all_null Nullable(String) CODEC(NONE),
            payload String CODEC(NONE)
        ) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 128",
    );

    // Encoded table: explicit DICT, FSST, RLE, Nullable(DICT), auto RLE null maps.
    run(
        &mut db,
        "CREATE TABLE encoded(
            id UInt64 CODEC(DELTA, BITPACK),
            cat String CODEC(DICT),
            url String CODEC(FSST),
            grp Int64 CODEC(RLE),
            opt_cat Nullable(String) CODEC(DICT),
            opt_all_nonnull Nullable(Int64) CODEC(RLE),
            opt_all_null Nullable(String) CODEC(FSST),
            payload String CODEC(FSST)
        ) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 128",
    );

    let mut values = String::new();
    let cats = ["alpha", "beta", "gamma", "delta", "omega", "zeta"];
    for i in 0..640u64 {
        if i > 0 {
            values.push(',');
        }
        let cat = cats[((i * 7 + 3) as usize) % cats.len()];
        let url = if i % 23 == 0 {
            format!("https://exact.example.com/special/{i}")
        } else {
            format!(
                "https://service.example.com/v1/resource/path_{:04}/item",
                i % 100
            )
        };
        let grp = ((i / 32) as i64) * 10;
        let opt_cat = if i % 5 == 0 {
            "NULL".to_string()
        } else {
            format!("'{cat}'")
        };
        let opt_nn = (i / 64) as i64;
        let payload = format!("payload-row-{i:04}-{cat}");
        values.push_str(&format!(
            "({i}, '{cat}', '{url}', {grp}, {opt_cat}, {opt_nn}, NULL, '{payload}')"
        ));
    }
    run(&mut db, &format!("INSERT INTO baseline VALUES {values}"));
    run(&mut db, &format!("INSERT INTO encoded VALUES {values}"));

    // Introduce delete masks and lightweight updates to verify pushdowns respect both!
    for tbl in ["baseline", "encoded"] {
        run(&mut db, &format!("DELETE FROM {tbl} WHERE id % 13 = 0"));
        run(
            &mut db,
            &format!("UPDATE {tbl} SET cat = 'patched_cat' WHERE id IN (5, 200, 500)"),
        );
    }

    let queries = [
        // Dict equality, inequality, IN, NOT IN
        "SELECT id, payload FROM {t} WHERE cat = 'gamma' ORDER BY id",
        "SELECT count() FROM {t} WHERE cat = 'gamma'",
        "SELECT id FROM {t} WHERE cat != 'alpha' AND grp >= 50 ORDER BY id",
        "SELECT id, cat FROM {t} WHERE cat IN ('beta', 'omega', 'patched_cat') ORDER BY id",
        "SELECT count() FROM {t} WHERE cat NOT IN ('alpha', 'beta')",
        // FSST equality, inequality, IN, NOT IN, LIKE
        "SELECT id, url FROM {t} WHERE url = 'https://exact.example.com/special/23' ORDER BY id",
        "SELECT count() FROM {t} WHERE url != 'https://exact.example.com/special/23'",
        "SELECT id FROM {t} WHERE url IN ('https://exact.example.com/special/46', 'https://exact.example.com/special/69', 'missing') ORDER BY id",
        "SELECT count() FROM {t} WHERE url NOT IN ('https://exact.example.com/special/46', 'https://exact.example.com/special/69')",
        "SELECT id FROM {t} WHERE url LIKE 'https://exact.example.com/special/%' ORDER BY id",
        // RLE numeric comparisons, BETWEEN, IN
        "SELECT id, grp FROM {t} WHERE grp = 70 ORDER BY id",
        "SELECT count() FROM {t} WHERE grp BETWEEN 30 AND 90",
        "SELECT id FROM {t} WHERE grp > 150 ORDER BY id",
        "SELECT id FROM {t} WHERE grp < 20 ORDER BY id",
        "SELECT id FROM {t} WHERE grp IN (0, 100, 190) ORDER BY id",
        // Nullable(Dict): IS NULL, IS NOT NULL, =, !=
        "SELECT count() FROM {t} WHERE opt_cat IS NULL",
        "SELECT count() FROM {t} WHERE opt_cat IS NOT NULL",
        "SELECT id, opt_cat FROM {t} WHERE opt_cat = 'delta' ORDER BY id",
        "SELECT count() FROM {t} WHERE opt_cat != 'delta'",
        // All-non-null RLE null map & All-null RLE null map
        "SELECT count() FROM {t} WHERE opt_all_nonnull IS NULL",
        "SELECT count() FROM {t} WHERE opt_all_nonnull IS NOT NULL",
        "SELECT id FROM {t} WHERE opt_all_nonnull >= 8 ORDER BY id",
        "SELECT count() FROM {t} WHERE opt_all_null IS NULL",
        "SELECT count() FROM {t} WHERE opt_all_null IS NOT NULL",
        "SELECT id FROM {t} WHERE opt_all_null = 'anything' ORDER BY id",
    ];

    for q in queries {
        let q_base = q.replace("{t}", "baseline");
        let q_enc = q.replace("{t}", "encoded");
        let expected = rows(&mut db, &q_base);
        let actual = rows(&mut db, &q_enc);
        assert_eq!(actual, expected, "mismatch for query: {q}");
    }
}

#[test]
fn zstd_dict_full_lifecycle_reopen_mutations_optimize_ttl_recompress_detach_attach_drop() {
    let root = std::env::temp_dir().join(format!(
        "coordinator_zstd_dict_lifecycle_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);

    let build_insert = |tbl: &str, start: u64, count: u64, part_tag: u64| {
        let mut sql = format!("INSERT INTO {tbl} VALUES ");
        let services = [
            "payments-gateway-eu-west",
            "checkout-orchestrator-v3",
            "fraud-scoring-pipeline",
            "ledger-settlement-worker",
            "subscription-billing-core",
        ];
        let events = [
            "checkout.session.authorized",
            "invoice.payment_succeeded",
            "refund.dispute.escalated",
            "payout.bank_transfer.settled",
            "customer.subscription.renewed",
        ];
        for k in 0..count {
            let i = start + k;
            if k > 0 {
                sql.push(',');
            }
            let mix = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let payload = format!(
                "{{\"service\":\"{}\",\"region\":\"us-east-1\",\"event\":\"{}\",\"id\":\"inv_{i:08}\",\"trace\":\"{:016x}\",\"customer\":\"cust_{:04}\",\"amount_cents\":{}}}",
                services[(mix as usize) % services.len()],
                events[((mix >> 8) as usize) % events.len()],
                mix ^ (i << 17),
                (mix >> 16) % 997,
                (mix >> 32) % 10000
            );
            sql.push_str(&format!(
                "({part_tag}, {i}, to_datetime('2000-01-01 00:00:00'), '{payload}')"
            ));
        }
        sql
    };

    {
        let mut db = coordinator_engine::open(&root).unwrap();
        run(
            &mut db,
            "CREATE TABLE events(
                p UInt64,
                id UInt64,
                ts DateTime,
                payload String CODEC(ZSTD_DICT(3))
            ) ENGINE = MergeColumns PARTITION BY p ORDER BY id
            SETTINGS index_step = 128, min_compression_block_size = 2048, max_compression_block_size = 4096",
        );
        run(&mut db, &build_insert("events", 0, 1024, 1));
        run(&mut db, &build_insert("events", 1024, 1024, 1));
        run(&mut db, &build_insert("events", 2048, 1024, 2));

        // Verify queries before reopen.
        assert_eq!(rows(&mut db, "SELECT count() FROM events"), ["3072"]);

        // Table using TTL ... RECOMPRESS CODEC(ZSTD_DICT(3)).
        run(
            &mut db,
            "CREATE TABLE archive_ttl(
                p UInt64,
                id UInt64,
                ts DateTime,
                payload String
            ) ENGINE = MergeColumns PARTITION BY p ORDER BY id
            TTL ts + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD_DICT(3))
            SETTINGS index_step = 128, min_compression_block_size = 2048, max_compression_block_size = 4096, merge_recompress_delay = 1000000",
        );
        run(&mut db, &build_insert("archive_ttl", 0, 1536, 1));
        run(&mut db, "OPTIMIZE TABLE archive_ttl FINAL");
        assert_eq!(
            rows(
                &mut db,
                "SELECT default_codec FROM system.data_parts WHERE table_name = 'archive_ttl' AND is_active"
            ),
            ["ZSTD_DICT(3)"]
        );
        assert_eq!(rows(&mut db, "SELECT count() FROM archive_ttl"), ["1536"]);
    }

    // Reopen from disk (tests recovery + PartMeta v18 + .zdict verification).
    {
        let mut db = coordinator_engine::open(&root).unwrap();
        assert_eq!(rows(&mut db, "SELECT count() FROM events"), ["3072"]);
        assert_eq!(rows(&mut db, "SELECT count() FROM archive_ttl"), ["1536"]);
        assert_eq!(
            rows(
                &mut db,
                "SELECT id FROM events WHERE payload LIKE '%\"id\":\"inv_00000500\"%'"
            ),
            ["500"]
        );

        // Mutations: DELETE + UPDATE (tests hard-linking and rewriting .zdict files).
        run(&mut db, "DELETE FROM events WHERE id % 100 = 0");
        run(
            &mut db,
            "UPDATE events SET payload = '{\"updated\":true}' WHERE id IN (1, 1501, 2501)",
        );
        assert_eq!(
            rows(
                &mut db,
                "SELECT count() FROM events WHERE payload = '{\"updated\":true}'"
            ),
            ["3"]
        );

        // OPTIMIZE TABLE FINAL merges partition 1's parts and retrains .zdict cleanly.
        run(&mut db, "OPTIMIZE TABLE events FINAL");
        assert_eq!(
            rows(
                &mut db,
                "SELECT count() FROM events WHERE payload = '{\"updated\":true}'"
            ),
            ["3"]
        );
        assert_eq!(
            rows(&mut db, "SELECT count() FROM events"),
            [(3072 - 31).to_string()]
        );

        // DETACH PARTITION + ATTACH PARTITION preserves .zdict files intact.
        run(&mut db, "CHANGE TABLE events DETACH PARTITION 2");
        assert_eq!(
            rows(&mut db, "SELECT count() FROM events WHERE p = 2"),
            ["0"]
        );
        run(&mut db, "CHANGE TABLE events ATTACH PARTITION 2");
        assert_eq!(
            rows(&mut db, "SELECT payload FROM events WHERE id = 2501"),
            ["{\"updated\":true}"]
        );

        // DROP TABLE cleans up cleanly.
        run(&mut db, "DROP TABLE events");
        run(&mut db, "DROP TABLE archive_ttl");
    }

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn deferred_encoded_prewhere_with_non_independent_stages_and_like_edge_cases() {
    let mut db = coordinator_engine::open_in_memory().unwrap();
    run(
        &mut db,
        "CREATE TABLE mixed_filters(
            id UInt64,
            cat String,
            body String,
            a Int64,
            b Int64
        ) ENGINE = MergeColumns ORDER BY id
        SETTINGS index_step = 128",
    );

    let mut sql = String::from("INSERT INTO mixed_filters VALUES ");
    for i in 0..512u64 {
        if i > 0 {
            sql.push(',');
        }
        let cat = match i % 4 {
            0 => "alpha",
            1 => "beta",
            2 => "gamma",
            _ => "delta",
        };
        let body = format!(
            "https://cdn.example.net/assets/v2/bucket_{}/item_{i:06}.json",
            i % 16
        );
        let a = (i % 30) as i64;
        let b = (i % 20) as i64;
        sql.push_str(&format!("({i}, '{cat}', '{body}', {a}, {b})"));
    }
    run(&mut db, &sql);

    // Stage 0 defers `cat` via StringPacked Dict pushdown while subsequent filter stages
    // share `b` (`independent_predicates = false`, `start = 0` in `prepare_granule`).
    let expected: Vec<String> = (0..512u64)
        .filter(|&i| i % 4 == 0 && ((i % 30) + (i % 20)) > 25 && (i % 20) > 10)
        .map(|i| format!("{i}|alpha|{}|{}", i % 30, i % 20))
        .collect();
    let got = rows(
        &mut db,
        "SELECT id, cat, a, b FROM mixed_filters WHERE cat = 'alpha' AND a + b > 25 AND b > 10 ORDER BY id",
    );
    assert_eq!(got, expected);

    // Trailing unescaped backslash in LIKE must still raise an error even when the length
    // bound would otherwise filter out all rows in a StringPacked FSST granule.
    let err = db
        .query("SELECT count() FROM mixed_filters WHERE body LIKE 'short\\\\'")
        .unwrap_err();
    assert_ne!(
        err.error_code(),
        ErrorCode::InternalError,
        "expected invalid escape error, not internal error: {err}"
    );

    // A 1-byte invalid UTF-8 value decodes via `from_utf8_lossy` to 3-byte U+FFFD; LIKE
    // length pre-filtering must not drop it when the pattern contains U+FFFD.
    run(
        &mut db,
        "CREATE TABLE invalid_utf8_fsst(id UInt64, s String) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 64",
    );
    let mut insert_bad = String::from("INSERT INTO invalid_utf8_fsst VALUES (0, '\\xFF')");
    for i in 1..256u64 {
        insert_bad.push_str(&format!(
            ", ({i}, 'https://service.example.org/records/partition_{}/entry_{i:05}')",
            i % 8
        ));
    }
    run(&mut db, &insert_bad);
    assert_eq!(
        rows(
            &mut db,
            "SELECT id FROM invalid_utf8_fsst WHERE s LIKE '\u{FFFD}'",
        ),
        ["0"]
    );
}
