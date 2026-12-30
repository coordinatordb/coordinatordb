/*!
 * Distributed execution helpers for `s3Cluster()` and `r2Cluster()`:
 *
 * - Explicit scatter lifecycle [`ClusterObjectScatterState`].
 * - Detection of `s3Cluster` / `r2Cluster` calls in `SELECT` and `INSERT INTO FUNCTION`.
 * - Deterministic size-balanced bin-packing of matched remote object keys across live shards.
 * - Per-shard AST rewriting (`s3Cluster` → `s3` / `r2Cluster` → `r2`) so each shard scans or
 *   writes only its assigned slice without repeating remote directory listings or duplicating rows.
 */

use coordinator_fileformat::archive::{ArchiveKind, parse_archive_spec};
use coordinator_functions::ObjectStorageKind;
use coordinator_sql::{
    Expr, Insert, InsertTarget, JoinTree, Layout, Literal, QualifiedName, Select, SelectBody,
    SelectCore, Statement, TableFunctionArg, TableOrSubquery, format_select, format_statement,
};
use coordinator_types::{Error, ErrorCode, Result};

/** Explicit lifecycle state machine for one distributed `s3Cluster` / `r2Cluster` scatter. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterObjectScatterState {
    /** Listing matched remote objects once on the coordinator. */
    ListingObjects,
    /** Dispatching rewritten per-shard queries to active shards. */
    DispatchingShards { active_shards: usize },
    /** Merging or streaming partial shard results back to the caller. */
    StreamingResults,
    /** All assigned shards completed cleanly. */
    Completed,
    /** Execution aborted due to an error or cancellation. */
    Aborted,
}

/** Parsed metadata for a top-level `s3Cluster(...)` or `r2Cluster(...)` call. */
#[derive(Debug, Clone)]
pub struct ObjectClusterCall {
    pub kind: ObjectStorageKind,
    pub cluster_name: String,
    /** Arguments after the leading `cluster_name` argument. */
    pub fn_args: Vec<TableFunctionArg>,
}

/** Recognize `s3Cluster` or `r2Cluster` (unqualified) and return its [`ObjectStorageKind`]. */
pub(crate) fn object_cluster_kind(name: &QualifiedName) -> Option<ObjectStorageKind> {
    if name.schema.is_some() {
        return None;
    }
    if name.name == "s3Cluster" {
        Some(ObjectStorageKind::S3)
    } else if name.name == "r2Cluster" {
        Some(ObjectStorageKind::R2)
    } else {
        None
    }
}

/** Extract a constant string literal from `TableFunctionArg::Expr(Expr::Literal(Literal::Text(..)))`. */
fn const_text_arg(arg: &TableFunctionArg) -> Option<&str> {
    match arg {
        TableFunctionArg::Expr(Expr::Literal(Literal::Text(s))) => Some(s.as_str()),
        _ => None,
    }
}

/**
 * Inspect a `SELECT` for a single top-level `FROM s3Cluster(...)` / `FROM r2Cluster(...)` source.
 */
pub(crate) fn detect_select_object_cluster(select: &Select) -> Option<ObjectClusterCall> {
    let SelectBody::Select(core) = &select.body else {
        return None;
    };
    let SelectCore::Query {
        from: Some(from), ..
    } = core
    else {
        return None;
    };
    let JoinTree::Table(TableOrSubquery::TableFunction {
        name,
        args,
        lateral: false,
        ..
    }) = from
    else {
        return None;
    };
    let kind = object_cluster_kind(name)?;
    if args.len() < 2 {
        return None;
    }
    let cluster_name = const_text_arg(&args[0])?.to_string();
    Some(ObjectClusterCall {
        kind,
        cluster_name,
        fn_args: args[1..].to_vec(),
    })
}

/**
 * Inspect an `INSERT INTO FUNCTION s3Cluster(...)` / `r2Cluster(...)` target.
 */
pub(crate) fn detect_insert_object_cluster(insert: &Insert) -> Option<ObjectClusterCall> {
    let InsertTarget::Function { name, args } = &insert.target else {
        return None;
    };
    let kind = object_cluster_kind(name)?;
    if args.len() < 2 {
        return None;
    }
    let cluster_name = const_text_arg(&args[0])?.to_string();
    Some(ObjectClusterCall {
        kind,
        cluster_name,
        fn_args: args[1..].to_vec(),
    })
}

/**
 * Distribute matched `(key, size)` objects across `shard_count` shards using deterministic
 * greedy size-balanced bin-packing (largest objects placed first onto the least-loaded shard).
 *
 * Returns a vector of length `shard_count`, each containing that shard's sorted key list.
 */
pub fn balance_keys_by_size(objects: &[(String, u64)], shard_count: usize) -> Vec<Vec<String>> {
    if shard_count == 0 {
        return Vec::new();
    }
    let mut indexed: Vec<(&str, u64)> = objects.iter().map(|(k, s)| (k.as_str(), *s)).collect();
    // Largest first, deterministic tie-break on key name.
    indexed.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    let mut loads = vec![0u64; shard_count];
    let mut bins: Vec<Vec<String>> = vec![Vec::new(); shard_count];

    for (key, size) in indexed {
        let mut best = 0usize;
        for idx in 1..shard_count {
            if loads[idx] < loads[best] {
                best = idx;
            }
        }
        loads[best] = loads[best].saturating_add(size.max(1));
        bins[best].push(key.to_string());
    }

    for bin in &mut bins {
        bin.sort();
    }
    bins
}

/**
 * Rewrite a `SELECT ... FROM s3Cluster/r2Cluster(cluster, ...)` statement for one shard so it
 * reads only `shard_keys` via `s3(...)` or `r2(...)`.
 *
 * Returns `None` when inline URL mode has multiple keys (inline URLs accept a single URL per call,
 * so the caller falls back to local or per-key execution).
 */
pub(crate) fn rewrite_select_for_shard(
    select: &Select,
    kind: ObjectStorageKind,
    shard_keys: &[String],
) -> Option<Select> {
    if shard_keys.is_empty() {
        return None;
    }
    let mut rewritten = select.clone();
    let SelectBody::Select(core) = &mut rewritten.body else {
        return None;
    };
    let SelectCore::Query {
        from: Some(from), ..
    } = core
    else {
        return None;
    };
    let JoinTree::Table(TableOrSubquery::TableFunction { name, args, .. }) = from else {
        return None;
    };
    if args.len() < 2 {
        return None;
    }
    let mut inner_args = args[1..].to_vec();
    let first = const_text_arg(&inner_args[0])?;
    if first.contains("://") {
        // Inline URL mode: only rewrite single-key assignments safely.
        if shard_keys.len() != 1 {
            return None;
        }
        let archive_spec = parse_archive_spec(first).ok().flatten();
        let outer_url = archive_spec
            .as_ref()
            .map_or(first, |spec| spec.outer.as_str());
        let mut rewritten_url = replace_inline_url_key(outer_url, &shard_keys[0])?;
        if let Some(member) = archive_spec
            .as_ref()
            .and_then(|spec| spec.member_pattern.as_deref())
        {
            rewritten_url.push_str("::");
            rewritten_url.push_str(member);
        }
        inner_args[0] = TableFunctionArg::Expr(Expr::Literal(Literal::Text(rewritten_url)));
    } else {
        // Named connection mode: replace arg[1] (key/glob) with `['k1', 'k2', ...]` (or `'k1'`).
        if inner_args.len() < 2 {
            return None;
        }
        let member_pattern = extract_named_archive_member_pattern(&inner_args[1]);
        let format_key = |k: &String| -> String {
            match member_pattern.as_deref() {
                Some(member) if ArchiveKind::from_path(k).is_some() => format!("{k}::{member}"),
                _ => k.clone(),
            }
        };
        let replacement = if shard_keys.len() == 1 {
            Expr::Literal(Literal::Text(format_key(&shard_keys[0])))
        } else {
            Expr::Array(
                shard_keys
                    .iter()
                    .map(|k| Expr::Literal(Literal::Text(format_key(k))))
                    .collect(),
            )
        };
        inner_args[1] = TableFunctionArg::Expr(replacement);
    }

    name.name = kind.as_str().to_string();
    *args = inner_args;
    Some(rewritten)
}

/** Format a rewritten per-shard `SELECT` into single-line SQL. */
pub(crate) fn format_shard_select(select: &Select) -> String {
    format_select(select, Layout::OneLine)
}

/**
 * Rewrite `INSERT INTO FUNCTION s3Cluster/r2Cluster(cluster, ...)` into per-shard
 * `INSERT INTO FUNCTION s3/r2(...)`, substituting `{shard}` or appending `_{shard_id}` before
 * the file extension so shards never overwrite each other's output files.
 */
pub(crate) fn rewrite_insert_for_shard(
    insert: &Insert,
    kind: ObjectStorageKind,
    shard_id: &str,
) -> Result<String> {
    let mut rewritten = insert.clone();
    let InsertTarget::Function { name, args } = &mut rewritten.target else {
        return Err(Error::internal("expected INSERT INTO FUNCTION target"));
    };
    if args.len() < 2 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{}Cluster() requires at least 2 arguments", kind.as_str()),
        ));
    }
    let mut inner_args = args[1..].to_vec();
    let first = const_text_arg(&inner_args[0]).ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant connection name or URL",
        )
    })?;
    if first.contains("://") {
        let updated = apply_shard_suffix(first, shard_id);
        inner_args[0] = TableFunctionArg::Expr(Expr::Literal(Literal::Text(updated)));
    } else {
        if inner_args.len() < 2 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Expected destination key path as second argument",
            ));
        }
        let key = const_text_arg(&inner_args[1]).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                "Expected constant string destination key",
            )
        })?;
        let updated = apply_shard_suffix(key, shard_id);
        inner_args[1] = TableFunctionArg::Expr(Expr::Literal(Literal::Text(updated)));
    }
    name.name = kind.as_str().to_string();
    *args = inner_args;
    format_statement(&Statement::Insert(Box::new(rewritten)), Layout::OneLine).ok_or_else(|| {
        Error::internal("failed to format rewritten per-shard INSERT INTO FUNCTION statement")
    })
}

fn extract_named_archive_member_pattern(arg: &TableFunctionArg) -> Option<String> {
    match arg {
        TableFunctionArg::Expr(Expr::Literal(Literal::Text(s))) => {
            parse_archive_spec(s).ok().flatten()?.member_pattern
        }
        TableFunctionArg::Expr(Expr::Array(items)) => items.iter().find_map(|item| {
            let Expr::Literal(Literal::Text(s)) = item else {
                return None;
            };
            parse_archive_spec(s).ok().flatten()?.member_pattern
        }),
        _ => None,
    }
}

fn replace_inline_url_key(url: &str, new_key: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let scheme_lower = scheme.to_ascii_lowercase();
    if matches!(scheme_lower.as_str(), "s3" | "r2") {
        let (bucket, _) = rest.split_once('/')?;
        return Some(format!("{scheme}://{bucket}/{new_key}"));
    }
    // Virtual-hosted AWS S3 (`<bucket>.s3[.<region>].amazonaws.com/<key>`) vs path-style (`host/<bucket>/<key>`).
    let (authority, path) = rest.split_once('/')?;
    let host = if authority.starts_with('[') {
        authority
            .split_once(']')
            .map(|(h, _)| &h[1..])
            .unwrap_or(authority)
    } else {
        authority.split(':').next().unwrap_or(authority)
    };
    if let Some(prefix) = host.strip_suffix(".amazonaws.com")
        && (prefix.contains(".s3.") || prefix.ends_with(".s3"))
    {
        return Some(format!("{scheme}://{authority}/{new_key}"));
    }
    let (bucket, _) = path.trim_start_matches('/').split_once('/')?;
    Some(format!("{scheme}://{authority}/{bucket}/{new_key}"))
}

fn apply_shard_suffix(path: &str, shard_id: &str) -> String {
    let safe_shard: String = shard_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if path.contains("{shard}") {
        return path.replace("{shard}", &safe_shard);
    }
    let (dir, file) = match path.rsplit_once('/') {
        Some((d, f)) => (Some(d), f),
        None => (None, path),
    };
    let updated_file = if let Some((stem, ext)) = file.split_once('.') {
        format!("{stem}_{safe_shard}.{ext}")
    } else {
        format!("{file}_{safe_shard}")
    };
    match dir {
        Some(d) => format!("{d}/{updated_file}"),
        None => updated_file,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_balanced_bin_packing_distributes_evenly() {
        let objects = vec![
            ("a.parquet".to_string(), 100),
            ("b.parquet".to_string(), 90),
            ("c.parquet".to_string(), 50),
            ("d.parquet".to_string(), 40),
        ];
        let bins = balance_keys_by_size(&objects, 2);
        assert_eq!(bins.len(), 2);
        // Shard 0 gets 100 + 40 = 140; Shard 1 gets 90 + 50 = 140.
        assert_eq!(bins[0], vec!["a.parquet", "d.parquet"]);
        assert_eq!(bins[1], vec!["b.parquet", "c.parquet"]);
    }

    #[test]
    fn shard_suffix_preserves_compound_extensions_and_templates() {
        assert_eq!(
            apply_shard_suffix("exports/out_{shard}.parquet", "shard-2"),
            "exports/out_shard-2.parquet"
        );
        assert_eq!(
            apply_shard_suffix("exports/orders.csv.zst", "node1"),
            "exports/orders_node1.csv.zst"
        );
    }

    fn parse_select_sql(sql: &str) -> Select {
        let mut ast = coordinator_sql::parse(sql).unwrap();
        match ast.statements.pop() {
            Some(Statement::Select(sel)) => *sel,
            other => panic!("expected SELECT, got {other:?}"),
        }
    }

    #[test]
    fn rewrite_select_preserves_archive_member_pattern_inline_and_named() {
        // Inline s3:// archive glob with ::member_pattern
        let sel = parse_select_sql(
            "SELECT * FROM s3Cluster('default', 's3://bkt/archives/*.zip::dir/*.csv')",
        );
        let rewritten = rewrite_select_for_shard(
            &sel,
            ObjectStorageKind::S3,
            &["archives/part1.zip".to_string()],
        )
        .unwrap();
        assert_eq!(
            format_shard_select(&rewritten),
            "SELECT * FROM s3('s3://bkt/archives/part1.zip::dir/*.csv')"
        );

        // Inline virtual-hosted AWS S3 archive glob with whitespace around ::
        let sel = parse_select_sql(
            "SELECT * FROM s3Cluster('default', 'https://mybkt.s3.us-east-1.amazonaws.com/logs/*.tar.gz :: sub/*.jsonl')",
        );
        let rewritten = rewrite_select_for_shard(
            &sel,
            ObjectStorageKind::S3,
            &["logs/day1.tar.gz".to_string()],
        )
        .unwrap();
        assert_eq!(
            format_shard_select(&rewritten),
            "SELECT * FROM s3('https://mybkt.s3.us-east-1.amazonaws.com/logs/day1.tar.gz::sub/*.jsonl')"
        );

        // Named connection glob with ::member_pattern (multiple shard keys)
        let sel =
            parse_select_sql("SELECT * FROM r2Cluster('default', 'conn', 'archives/*.zip::*.csv')");
        let rewritten = rewrite_select_for_shard(
            &sel,
            ObjectStorageKind::R2,
            &["archives/a.zip".to_string(), "archives/b.zip".to_string()],
        )
        .unwrap();
        assert_eq!(
            format_shard_select(&rewritten),
            "SELECT * FROM r2('conn', ['archives/a.zip::*.csv', 'archives/b.zip::*.csv'])"
        );

        // Named connection array of archive specs with ::member_pattern (single shard key)
        let sel = parse_select_sql(
            "SELECT * FROM s3Cluster('default', 'conn', ['a.zip::dir/*.csv', 'b.zip::dir/*.csv'])",
        );
        let rewritten =
            rewrite_select_for_shard(&sel, ObjectStorageKind::S3, &["a.zip".to_string()]).unwrap();
        assert_eq!(
            format_shard_select(&rewritten),
            "SELECT * FROM s3('conn', 'a.zip::dir/*.csv')"
        );

        // Plain non-archive glob stays untouched
        let sel = parse_select_sql("SELECT * FROM s3Cluster('default', 'conn', 'data/*.parquet')");
        let rewritten = rewrite_select_for_shard(
            &sel,
            ObjectStorageKind::S3,
            &["data/p1.parquet".to_string()],
        )
        .unwrap();
        assert_eq!(
            format_shard_select(&rewritten),
            "SELECT * FROM s3('conn', 'data/p1.parquet')"
        );
    }
}
