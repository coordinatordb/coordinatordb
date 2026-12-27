/*!
 * JSON aggregates `json_agg(X)` and `json_object_agg(K, V)`.
 *
 * Unlike `-Null` aggregates, both preserve SQL `NULL` values inside their JSON output as
 * JSON `null` (`json_agg` includes `null` array elements; `json_object_agg` writes `null`
 * member values while rejecting `NULL` keys with `INVALID_ARGUMENT`). Both return
 * `Nullable(String)`: `NULL` for a group with zero rows, and a compact RFC 8259 JSON text
 * otherwise.
 *
 * # State formats
 *
 * - `json_agg(X)`: `VarUInt` element count followed by `VarUInt`-prefixed comma-separated
 *   JSON element bytes (without surrounding `[` and `]`).
 * - `json_object_agg(K, V)`: `VarUInt` entry count followed by `count` pairs of
 *   `VarUInt`-prefixed UTF-8 key bytes and `VarUInt`-prefixed JSON value bytes, in
 *   insertion order. Merging replays upserts in order so duplicate keys retain the latest
 *   value without emitting duplicate JSON object members.
 */

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, Result, TextStyle, Value, write_json_string, write_text,
};

use super::state::{corrupt, read_string, read_var_uint, write_string, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};
use crate::value_text::plain;

/** Build a hash index once a `json_object_agg` group exceeds this many distinct keys. */
const OBJECT_INDEX_THRESHOLD: usize = 16;

/** Register `json_agg` (1 argument) and `json_object_agg` (2 arguments). */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("json_agg", Arity::Exact(1), Arc::new(JsonAgg));
    reg.add_aggregate("json_object_agg", Arity::Exact(2), Arc::new(JsonObjectAgg));
}

/** `json_agg(expr)`: aggregate values of a group into a JSON array string. */
#[derive(Debug)]
struct JsonAgg;

impl AggregateFunction for JsonAgg {
    fn bind(&self, _: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        let value_ty = args[0].remove_low_cardinality_recursive();
        Ok(BoundAggregate {
            return_type: DataType::String.make_nullable(),
            kernel: Arc::new(JsonAggKernel { value_ty }),
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        false
    }

    /** Concatenating serialized element lists in scan order matches sequential stepping. */
    fn merges_in_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

/** Bound `json_agg` kernel holding the unwrapped input value type. */
#[derive(Debug)]
struct JsonAggKernel {
    /** Argument type with `LowCardinality` removed and `Nullable` preserved. */
    value_ty: DataType,
}

impl AggregateKernel for JsonAggKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(JsonAggAcc {
            value_ty: self.value_ty.clone(),
            count: 0,
            buf: Vec::new(),
        })
    }
}

/** Per-group accumulator for `json_agg`. */
struct JsonAggAcc {
    /** Argument type used to render each value as JSON. */
    value_ty: DataType,
    /** Number of rows stepped into this group. */
    count: u64,
    /** Comma-separated JSON elements without surrounding brackets. */
    buf: Vec<u8>,
}

impl AggregateAccumulator for JsonAggAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if other.count == 0 {
            return true;
        }
        if self.count > 0 {
            self.buf.push(b',');
        }
        self.buf.extend_from_slice(&other.buf);
        self.count = self.count.saturating_add(other.count);
        true
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if self.count > 0 {
            self.buf.push(b',');
        }
        write_text(&self.value_ty, &args[0], TextStyle::Json, &mut self.buf);
        self.count = self.count.saturating_add(1);
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        if self.count == 0 {
            return Ok(Value::Null);
        }
        let mut out = Vec::with_capacity(self.buf.len() + 2);
        out.push(b'[');
        out.extend_from_slice(&self.buf);
        out.push(b']');
        Ok(Value::String(out.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.count, out);
        write_string(&self.buf, out);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let other_count = read_var_uint(input)?;
        let other_buf = read_string(input)?;
        if other_count == 0 {
            if !other_buf.is_empty() {
                return Err(corrupt("a json_agg state with zero elements has bytes"));
            }
            return Ok(());
        }
        if other_buf.is_empty() {
            return Err(corrupt("a json_agg state with elements has no bytes"));
        }
        if self.count > 0 {
            self.buf.push(b',');
        }
        self.buf.extend_from_slice(other_buf);
        self.count = self.count.saturating_add(other_count);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.buf.capacity()
    }
}

/** `json_object_agg(key, value)`: aggregate key/value pairs into a JSON object string. */
#[derive(Debug)]
struct JsonObjectAgg;

impl AggregateFunction for JsonObjectAgg {
    fn bind(&self, _: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        let key_ty = args[0].remove_low_cardinality_recursive();
        let value_ty = args[1].remove_low_cardinality_recursive();
        Ok(BoundAggregate {
            return_type: DataType::String.make_nullable(),
            kernel: Arc::new(JsonObjectAggKernel { key_ty, value_ty }),
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        false
    }

    /** Replaying upserts left-to-right preserves last-value-wins semantics for duplicate keys. */
    fn merges_in_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

/** Bound `json_object_agg` kernel holding the unwrapped key and value types. */
#[derive(Debug)]
struct JsonObjectAggKernel {
    /** Key argument type with `LowCardinality` removed and `Nullable` preserved. */
    key_ty: DataType,
    /** Value argument type with `LowCardinality` removed and `Nullable` preserved. */
    value_ty: DataType,
}

impl AggregateKernel for JsonObjectAggKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(JsonObjectAggAcc {
            key_ty: self.key_ty.clone(),
            value_ty: self.value_ty.clone(),
            entries: Vec::new(),
            index: None,
            key_bytes: 0,
            val_bytes: 0,
        })
    }
}

/**
 * Format a non-NULL key argument as UTF-8 member text: `FixedString` loses trailing zero
 * padding, `String` uses its bytes directly, and other types use `TextStyle::Plain`.
 */
fn format_object_key<'a>(ty: &DataType, value: &'a Value) -> Cow<'a, str> {
    let mut current_ty = ty;
    while let DataType::Nullable(inner) | DataType::LowCardinality(inner) = current_ty {
        current_ty = inner;
    }
    match (current_ty, value) {
        (DataType::FixedString(_), Value::String(bytes)) => {
            let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
            String::from_utf8_lossy(&bytes[..end])
        }
        (DataType::String, Value::String(bytes)) => String::from_utf8_lossy(bytes),
        _ => match plain(current_ty, value) {
            (DataType::FixedString(_), Value::String(bytes)) => {
                let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                Cow::Owned(String::from_utf8_lossy(&bytes[..end]).into_owned())
            }
            (DataType::String, Value::String(bytes)) => {
                Cow::Owned(String::from_utf8_lossy(bytes).into_owned())
            }
            _ => {
                let mut buf = Vec::new();
                write_text(ty, value, TextStyle::Plain, &mut buf);
                match String::from_utf8(buf) {
                    Ok(s) => Cow::Owned(s),
                    Err(err) => Cow::Owned(String::from_utf8_lossy(err.as_bytes()).into_owned()),
                }
            }
        },
    }
}

/** Per-group accumulator for `json_object_agg` with deduplicated deterministic key order. */
struct JsonObjectAggAcc {
    /** Key argument type. */
    key_ty: DataType,
    /** Value argument type. */
    value_ty: DataType,
    /** Unique `(key, pre-serialized JSON value)` pairs in first-seen key order. */
    entries: Vec<(Box<str>, Box<[u8]>)>,
    /** Lookup map promoted once `entries.len() > OBJECT_INDEX_THRESHOLD`. */
    index: Option<HashMap<Box<str>, usize>>,
    /** Total heap bytes of keys stored in `entries`. */
    key_bytes: usize,
    /** Total heap bytes of serialized JSON values stored in `entries`. */
    val_bytes: usize,
}

impl JsonObjectAggAcc {
    /** Insert a new key or update an existing key's JSON value in place (last value wins). */
    fn upsert(&mut self, key: &str, value: Box<[u8]>) {
        if let Some(index) = &mut self.index {
            if let Some(&pos) = index.get(key) {
                let old_len = self.entries[pos].1.len();
                self.val_bytes = self.val_bytes - old_len + value.len();
                self.entries[pos].1 = value;
                return;
            }
            let pos = self.entries.len();
            let owned_key: Box<str> = key.into();
            self.key_bytes += owned_key.len();
            self.val_bytes += value.len();
            index.insert(owned_key.clone(), pos);
            self.entries.push((owned_key, value));
            return;
        }
        if let Some((_, existing_value)) = self.entries.iter_mut().find(|(k, _)| &**k == key) {
            let old_len = existing_value.len();
            self.val_bytes = self.val_bytes - old_len + value.len();
            *existing_value = value;
            return;
        }
        let owned_key: Box<str> = key.into();
        self.key_bytes += owned_key.len();
        self.val_bytes += value.len();
        self.entries.push((owned_key, value));
        if self.entries.len() > OBJECT_INDEX_THRESHOLD {
            let mut map = HashMap::with_capacity(self.entries.len() * 2);
            for (pos, (k, _)) in self.entries.iter().enumerate() {
                map.insert(k.clone(), pos);
            }
            self.index = Some(map);
        }
    }
}

impl AggregateAccumulator for JsonObjectAggAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        for (k, v) in &other.entries {
            self.upsert(k, v.clone());
        }
        true
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "json_object_agg key must not be NULL",
            ));
        }
        let key = format_object_key(&self.key_ty, &args[0]);
        let mut val_buf = Vec::new();
        write_text(&self.value_ty, &args[1], TextStyle::Json, &mut val_buf);
        self.upsert(&key, val_buf.into_boxed_slice());
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        if self.entries.is_empty() {
            return Ok(Value::Null);
        }
        let mut out =
            Vec::with_capacity(self.key_bytes + self.val_bytes + self.entries.len() * 4 + 2);
        out.push(b'{');
        for (i, (key, value)) in self.entries.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write_json_string(key.as_bytes(), &mut out);
            out.push(b':');
            out.extend_from_slice(value);
        }
        out.push(b'}');
        Ok(Value::String(out.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.entries.len() as u64, out);
        for (key, value) in &self.entries {
            write_string(key.as_bytes(), out);
            write_string(value, out);
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        let count = usize::try_from(count).map_err(|_| {
            corrupt(format!(
                "json_object_agg entry count {count} does not fit usize"
            ))
        })?;
        // Each entry takes at least two length-prefix bytes in the serialized stream.
        if count > input.len() / 2 {
            return Err(corrupt(format!(
                "json_object_agg entry count {count} exceeds remaining {} bytes",
                input.len()
            )));
        }
        for _ in 0..count {
            let key_bytes = read_string(input)?;
            let key = std::str::from_utf8(key_bytes)
                .map_err(|_| corrupt("json_object_agg state key is not valid UTF-8"))?;
            let val_bytes = read_string(input)?;
            if val_bytes.is_empty() {
                return Err(corrupt("json_object_agg state value is empty"));
            }
            self.upsert(key, val_bytes.into());
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        let entries_cap = self.entries.capacity() * std::mem::size_of::<(Box<str>, Box<[u8]>)>();
        let index_bytes = self.index.as_ref().map_or(0, |map| {
            map.capacity() * (std::mem::size_of::<Box<str>>() + std::mem::size_of::<usize>() + 1)
                + self.key_bytes
        });
        self.key_bytes + self.val_bytes + entries_cap + index_bytes
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{Collation, DataType, ErrorCode, Value};

    use crate::testing::{Ctx, aggregate, bind_aggregate};

    fn agg_text(name: &str, types: &[&str], rows: &[Vec<Value>]) -> (Option<String>, DataType) {
        let (v, t) =
            aggregate(name, types, rows).unwrap_or_else(|e| panic!("{name}: {}", e.message()));
        let text = match v {
            Value::Null => None,
            Value::String(bytes) => Some(String::from_utf8(bytes.into_vec()).unwrap()),
            other => panic!("expected Nullable(String), got {other:?}"),
        };
        (text, t)
    }

    #[test]
    fn json_agg_serializes_values_and_preserves_nulls() {
        let nullable_str = DataType::String.make_nullable();
        assert_eq!(
            agg_text("json_agg", &["Int64"], &[]),
            (None, nullable_str.clone())
        );
        let rows = [
            vec![Value::Int64(1)],
            vec![Value::Null],
            vec![Value::Int64(2)],
        ];
        assert_eq!(
            agg_text("json_agg", &["Nullable(Int64)"], &rows),
            (Some("[1,null,2]".into()), nullable_str.clone())
        );
        let nulls = [vec![Value::Null], vec![Value::Null]];
        assert_eq!(
            agg_text("json_agg", &["Nullable(Nothing)"], &nulls),
            (Some("[null,null]".into()), nullable_str.clone())
        );
        let strings = [vec![Value::string("a\"b")], vec![Value::string("c\nd")]];
        assert_eq!(
            agg_text("json_agg", &["LowCardinality(String)"], &strings),
            (Some(r#"["a\"b","c\nd"]"#.into()), nullable_str)
        );
    }

    #[test]
    fn json_agg_state_round_trip_and_window_refinalize() {
        let mut ctx = Ctx::default();
        let bound = bind_aggregate("json_agg", Collation::Binary, &["Nullable(Int64)"]);
        let mut left = bound.kernel.new_accumulator();
        left.step(&[Value::Int64(1)], &mut ctx).unwrap();
        assert_eq!(left.finalize(&mut ctx).unwrap(), Value::string("[1]"));
        left.step(&[Value::Null], &mut ctx).unwrap();
        assert_eq!(left.finalize(&mut ctx).unwrap(), Value::string("[1,null]"));

        let mut right = bound.kernel.new_accumulator();
        right.step(&[Value::Int64(3)], &mut ctx).unwrap();

        let mut left_bytes = Vec::new();
        let mut right_bytes = Vec::new();
        left.write_state(&mut left_bytes).unwrap();
        right.write_state(&mut right_bytes).unwrap();

        let mut merged = bound.kernel.new_accumulator();
        merged.merge_state(&mut &left_bytes[..]).unwrap();
        merged.merge_state(&mut &right_bytes[..]).unwrap();
        assert_eq!(
            merged.finalize(&mut ctx).unwrap(),
            Value::string("[1,null,3]")
        );
    }

    #[test]
    fn json_object_agg_deduplicates_keys_preserves_null_values_and_rejects_null_keys() {
        let nullable_str = DataType::String.make_nullable();
        assert_eq!(
            agg_text("json_object_agg", &["String", "Int64"], &[]),
            (None, nullable_str.clone())
        );
        let rows = [
            vec![Value::string("a"), Value::Int64(1)],
            vec![Value::string("b"), Value::Null],
            vec![Value::string("a"), Value::Int64(2)],
        ];
        assert_eq!(
            agg_text("json_object_agg", &["String", "Nullable(Int64)"], &rows),
            (Some(r#"{"a":2,"b":null}"#.into()), nullable_str.clone())
        );
        // FixedString keys trim trailing zero padding; scalar keys format as text.
        let fixed_rows = [vec![Value::string("k\0\0"), Value::UInt64(1)]];
        assert_eq!(
            agg_text("json_object_agg", &["FixedString(3)", "Bool"], &fixed_rows).0,
            Some(r#"{"k":true}"#.into())
        );
        let int_keys = [vec![Value::Int64(42), Value::string("ok")]];
        assert_eq!(
            agg_text("json_object_agg", &["Int64", "String"], &int_keys).0,
            Some(r#"{"42":"ok"}"#.into())
        );
        let err = aggregate(
            "json_object_agg",
            &["Nullable(String)", "Int64"],
            &[vec![Value::Null, Value::Int64(1)]],
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    #[test]
    fn json_object_agg_promotes_index_and_round_trips_state() {
        let mut ctx = Ctx::default();
        let bound = bind_aggregate("json_object_agg", Collation::Binary, &["String", "Int64"]);
        let mut acc = bound.kernel.new_accumulator();
        for i in 0..24i64 {
            acc.step(&[Value::string(format!("k{i}")), Value::Int64(i)], &mut ctx)
                .unwrap();
        }
        // Overwrite an existing key after HashMap promotion.
        acc.step(&[Value::string("k3"), Value::Int64(300)], &mut ctx)
            .unwrap();
        assert!(acc.heap_bytes() > 0);

        let mut state = Vec::new();
        acc.write_state(&mut state).unwrap();
        let mut merged = bound.kernel.new_accumulator();
        merged.merge_state(&mut &state[..]).unwrap();
        merged
            .step(&[Value::string("k0"), Value::Int64(999)], &mut ctx)
            .unwrap();
        let Value::String(text) = merged.finalize(&mut ctx).unwrap() else {
            panic!("expected JSON object string");
        };
        let text = String::from_utf8(text.into_vec()).unwrap();
        assert!(text.starts_with(r#"{"k0":999,"k1":1,"k2":2,"k3":300,"#));
        assert!(text.ends_with(r#","k23":23}"#));
    }
}
