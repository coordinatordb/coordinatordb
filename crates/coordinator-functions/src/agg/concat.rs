/*!
 * `groupConcat(X)` and `groupConcat(X, SEP)`, also named `group_concat` and
 * `string_agg`, which follow `groupConcat`.
 *
 * They concatenate the texts of the `X` values of a group (as `to_string` writes them: a
 * `String` as its bytes, a `FixedString` without its zero padding, a `Date` as
 * `2024-01-31`, an `Array` as `['a','b']`), joined by the separator, which appears
 * *between* nonempty texts only and is the empty string when not given: `group_concat(x)` over
 * `'a'`, `'b'` is `'ab'`. The result is a `String`, empty over no rows; the `-Null`
 * combinator ([`bind_skipping_nulls`]) skips the NULLs of a `Nullable` `X`. The NULL a
 * `Variant` or `Dynamic` `X` holds is written `ᴺᵁᴸᴸ`.
 *
 * The SQL binder requires a literal `String` separator. The
 * accumulator receives that same separator on each step.
 *
 * # States
 *
 * * `groupConcat(X)`: the text so far, a `VarUInt` length and the bytes:
 *   `groupConcatState(x)` over `'a'`, `'b'` is `02 61 62`.
 * * `groupConcat(X, SEP)`: the text the same way, then a
 *   byte 1 and the separator of the group's first value (a `VarUInt` length and the
 *   bytes), or a byte 0 when the group has no value. Merging a group after another puts
 *   that separator between their texts, where it would have gone had one group stepped
 *   both groups' rows.
 */

use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{Collation, DataType, Result, TextStyle, Value, write_text};

use super::bind_skipping_nulls;
use super::state::{corrupt, read_flag, read_string, write_string};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_aggregate_argument;

/** Register `groupConcat` and its aliases `group_concat` and `string_agg`, each of 1 or 2 arguments. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    for name in ["groupConcat", "group_concat", "string_agg"] {
        reg.add_aggregate(name, Arity::Range(1, 2), Arc::new(GroupConcat));
    }
}

/** `groupConcat`, `group_concat`, and `string_agg`. */
#[derive(Debug)]
struct GroupConcat;

impl AggregateFunction for GroupConcat {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        if let Some(separator) = args.get(1)
            && *separator != DataType::String
        {
            return Err(illegal_aggregate_argument(name, separator));
        }
        let separated = args.len() == 2;
        bind_skipping_nulls(&args[..1], |types| {
            let value = types[0].clone();
            Ok((
                DataType::String,
                Arc::new(ConcatKernel { value, separated }) as Arc<dyn AggregateKernel>,
            ))
        })
    }
}

/** `groupConcat` bound to the type of `X`. */
#[derive(Debug)]
struct ConcatKernel {
    /** The type of `X`. */
    value: DataType,
    /** The call has a separator argument. */
    separated: bool,
}

impl AggregateKernel for ConcatKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(ConcatAcc {
            value: self.value.clone(),
            separated: self.separated,
            out: Vec::new(),
            seen: false,
            first_separator: None,
        })
    }
}

/** The running concatenation of one group. */
struct ConcatAcc {
    /** The type of `X`. */
    value: DataType,
    /** The call has a separator argument, so the state carries `first_separator`. */
    separated: bool,
    /** The joined text so far, built in place across steps. */
    out: Vec<u8>,
    /** A value has been appended, so the next one gets a separator before it. */
    seen: bool,
    /**
     * With a separator argument, the separator of the group's first value, once it has
     * one: a merge puts it between an earlier group's text and this one's.
     */
    first_separator: Option<Box<[u8]>>,
}

impl AggregateAccumulator for ConcatAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        let previous_len = self.out.len();
        if self.seen
            && let Some(Value::String(separator)) = args.get(1)
        {
            self.out.extend_from_slice(separator);
        }
        let text_start = self.out.len();
        match (&self.value, &args[0]) {
            // Only a Variant's or a Dynamic's NULL reaches here: the -Null combinator
            // skips a Nullable X's.
            (_, Value::Null) => self.out.extend_from_slice("ᴺᵁᴸᴸ".as_bytes()),
            (DataType::FixedString(_), Value::String(bytes)) => {
                let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                self.out.extend_from_slice(&bytes[..end]);
            }
            (ty, v) => write_text(ty, v, TextStyle::Plain, &mut self.out),
        }
        // The engine skips empty converted texts, including a Dynamic String. Write
        // directly into the accumulator and undo only its separator, avoiding a
        // temporary formatting allocation for every input row.
        if self.out.len() == text_start {
            self.out.truncate(previous_len);
            return Ok(());
        }
        if !self.seen
            && let Some(Value::String(separator)) = args.get(1)
        {
            self.first_separator = Some(separator.clone());
        }
        self.seen = true;
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        // Clone rather than take: `finalize` must be re-callable for window frames.
        Ok(Value::string(&self.out))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_string(&self.out, out);
        if self.separated {
            match &self.first_separator {
                Some(separator) if self.seen => {
                    out.push(1);
                    write_string(separator, out);
                }
                _ => out.push(0),
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let text = read_string(input)?;
        if !self.separated {
            // Joined with no separator, a group whose values were empty strings is the
            // same as a group without values.
            self.out.extend_from_slice(text);
            self.seen |= !text.is_empty();
            return Ok(());
        }
        if !read_flag(input, "the separator flag of a groupConcat state")? {
            if !text.is_empty() {
                return Err(corrupt("a groupConcat state without values has text"));
            }
            return Ok(());
        }
        let separator = read_string(input)?;
        if self.seen {
            self.out.extend_from_slice(separator);
        } else {
            self.first_separator = Some(separator.into());
            self.seen = true;
        }
        self.out.extend_from_slice(text);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.out.capacity() + self.first_separator.as_ref().map_or(0, |s| s.len())
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode, Value};

    use crate::testing::aggregate;

    /** The text of `name` over the rows `rows` of arguments of the types named `types`, with its type. */
    fn concat(name: &str, types: &[&str], rows: &[Vec<Value>]) -> (Option<String>, String) {
        let (v, t) =
            aggregate(name, types, rows).unwrap_or_else(|e| panic!("{name}: {}", e.message()));
        let text = match v {
            Value::String(b) => Some(String::from_utf8(b.into_vec()).unwrap()),
            Value::Null => None,
            other => panic!("expected a String, got {other:?}"),
        };
        (text, t.to_string())
    }

    fn one(values: &[Value]) -> Vec<Vec<Value>> {
        values.iter().map(|v| vec![v.clone()]).collect()
    }

    #[test]
    fn the_default_separator_is_empty() {
        let rows = one(&[Value::string("a"), Value::string("b"), Value::string("c")]);
        assert_eq!(
            concat("group_concat", &["String"], &rows),
            (Some("abc".into()), "String".into())
        );
        assert_eq!(
            concat("string_agg", &["String"], &rows).0.as_deref(),
            Some("abc")
        );
    }

    #[test]
    fn the_separator_goes_between_values() {
        let rows = [
            vec![Value::string("a"), Value::string("; ")],
            vec![Value::string("b"), Value::string("; ")],
        ];
        assert_eq!(
            concat("group_concat", &["String", "String"], &rows)
                .0
                .as_deref(),
            Some("a; b")
        );
        // A constant separator preserves arbitrary bytes, including NUL.
        let rows = [
            vec![Value::string("a"), Value::string([0])],
            vec![Value::string("b"), Value::string([0])],
        ];
        assert_eq!(
            concat("string_agg", &["String", "String"], &rows)
                .0
                .as_deref(),
            Some("a\0b")
        );
    }

    #[test]
    fn empty_texts_do_not_add_separators() {
        for values in [["", "a", "", "b", ""], ["", "", "", "", ""]] {
            let rows: Vec<_> = values
                .iter()
                .map(|s| vec![Value::string(s), Value::string("-")])
                .collect();
            let expected = values
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join("-");
            assert_eq!(
                concat("groupConcat", &["String", "String"], &rows)
                    .0
                    .as_deref(),
                Some(expected.as_str())
            );
            let rows: Vec<_> = rows
                .into_iter()
                .map(|mut row| {
                    row[0] = Value::Dynamic(Box::new((DataType::String, row[0].clone())));
                    row
                })
                .collect();
            assert_eq!(
                concat("groupConcat", &["Dynamic", "String"], &rows)
                    .0
                    .as_deref(),
                Some(expected.as_str())
            );
        }
    }

    #[test]
    fn values_are_written_as_to_string_writes_them() {
        assert_eq!(
            concat(
                "group_concat",
                &["Float64"],
                &one(&[Value::Float64(1.5), Value::Float64(2.0)])
            )
            .0
            .as_deref(),
            Some("1.52")
        );
        assert_eq!(
            concat(
                "group_concat",
                &["Bool"],
                &one(&[Value::UInt64(1), Value::UInt64(0)])
            )
            .0
            .as_deref(),
            Some("truefalse")
        );
        assert_eq!(
            concat("group_concat", &["Date"], &one(&[Value::UInt64(1)]))
                .0
                .as_deref(),
            Some("1970-01-02")
        );
        let arr = Value::Array(vec![Value::Null, Value::string("x'y")].into());
        assert_eq!(
            concat("group_concat", &["Array(Nullable(String))"], &one(&[arr]))
                .0
                .as_deref(),
            Some(r"[NULL,'x\'y']")
        );
        // A FixedString loses its zero padding.
        let fixed = one(&[Value::string("a\0\0"), Value::string("bc\0")]);
        let rows: Vec<Vec<Value>> = fixed
            .into_iter()
            .map(|mut r| {
                r.push(Value::string("|"));
                r
            })
            .collect();
        assert_eq!(
            concat("group_concat", &["FixedString(3)", "String"], &rows)
                .0
                .as_deref(),
            Some("a|bc")
        );
    }

    #[test]
    fn nulls_of_a_nullable_value_are_skipped() {
        let rows = one(&[Value::string("a"), Value::Null, Value::string("c")]);
        assert_eq!(
            concat("group_concat", &["Nullable(String)"], &rows),
            (Some("ac".into()), "Nullable(String)".into())
        );
        assert_eq!(
            concat("group_concat", &["Nullable(String)"], &one(&[Value::Null])).0,
            None
        );
        assert_eq!(concat("group_concat", &["Nullable(String)"], &[]).0, None);
        assert_eq!(
            concat("group_concat", &["String"], &[]),
            (Some(String::new()), "String".into())
        );
    }

    #[test]
    fn the_null_of_a_variant_is_written() {
        let rows = one(&[Value::Variant(Box::new((0, Value::UInt64(1)))), Value::Null]);
        let rows: Vec<Vec<Value>> = rows
            .into_iter()
            .map(|mut r| {
                r.push(Value::string(","));
                r
            })
            .collect();
        assert_eq!(
            concat("group_concat", &["Variant(UInt8)", "String"], &rows),
            (Some("1,ᴺᵁᴸᴸ".into()), "String".into())
        );
    }

    #[test]
    fn the_separator_must_be_a_string() {
        for separator in [
            "Int64",
            "FixedString(1)",
            "Nullable(String)",
            "LowCardinality(String)",
        ] {
            let e = aggregate("group_concat", &["String", separator], &[]).unwrap_err();
            assert_eq!(
                e.error_code(),
                ErrorCode::IllegalTypeOfArgument,
                "{separator}"
            );
        }
        let (_, t) = aggregate("group_concat", &["Int64", "String"], &[]).unwrap();
        assert_eq!(t, DataType::String);
    }
}
