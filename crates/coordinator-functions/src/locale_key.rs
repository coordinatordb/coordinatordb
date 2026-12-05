/*!
 * The sort key of an `ORDER BY ... COLLATE 'locale'` term.
 *
 * The engine sorts a term with a locale by comparing its strings under the locale's
 * collation, and every other part of the key as usual. The planner gets the same order
 * from the plain sort: it wraps the term's key in a [`LocaleSortKey`], which replaces
 * each string of the key with its sort key under the locale (bytes that compare as the
 * strings do under the collation, see [`LocaleCollator`]), and sorts by the result as
 * by any other key, under the `BINARY` collation. NULLs, arrays, tuples, and the
 * values beside the strings keep their place, so they order as they would without the
 * locale.
 */

use std::sync::Arc;

use coordinator_collation::LocaleCollator;
use coordinator_expr::{BoundScalar, FnContext, ScalarFunction, ScalarKernel};
use coordinator_types::{ArgType, Collation, DataType, Error, ErrorCode, Result, TupleDef, Value};

/**
 * The locale sort key of the values of one type: as a scalar function of one argument
 * of that type, the argument with each of its strings replaced by the string's sort key
 * under the locale.
 *
 * The key of a value has the value's type with every `LowCardinality` taken off (a key
 * is not one of the column's values) and is ordered as the value is under the locale:
 * `Array(String)` and `Tuple(String, UInt8)` values compare element by element, their
 * strings by the locale. It is not a function SQL can call by name; the planner makes
 * one for each `ORDER BY` term with a locale.
 *
 * # Examples
 *
 * ```
 * use coordinator_functions::LocaleSortKey;
 * use coordinator_types::{DataType, ErrorCode, Value};
 *
 * let de = LocaleSortKey::new("de", &DataType::String)?;
 * let key = |s: &str| match de.key(&Value::String(s.as_bytes().into())) {
 *     Ok(Value::String(k)) => k,
 *     other => panic!("{other:?}"),
 * };
 * // German sorts `ä` before `b`, though its bytes come after those of `z`.
 * assert!(key("ä") < key("b"));
 *
 * // The key of an array keys its strings and drops `LowCardinality` from the type.
 * let ty = DataType::from_name("Array(LowCardinality(Nullable(String)))").unwrap();
 * assert_eq!(LocaleSortKey::new("de", &ty)?.return_type().to_string(), "Array(Nullable(String))");
 *
 * let e = LocaleSortKey::new("sv", &DataType::UInt8).unwrap_err();
 * assert_eq!(e.error_code(), ErrorCode::BadCollation);
 * # Ok::<(), coordinator_types::Error>(())
 * ```
 */
#[derive(Debug)]
pub struct LocaleSortKey {
    /** The collator of the locale. */
    collator: Arc<LocaleCollator>,
    /** Where the strings are in a value of the keyed type. */
    node: Arc<Node>,
    /** The type of the keys: the keyed type without `LowCardinality`. */
    return_type: DataType,
}

/** Where the strings a locale orders are in a value of a type. */
#[derive(Debug)]
enum Node {
    /** A string. */
    String,
    /** NULL or a value of the inner type. */
    Nullable(Box<Node>),
    /** The elements of an array. */
    Array(Box<Node>),
    /** The elements of a tuple, by position: `None` for one that holds no string. */
    Tuple(Box<[Option<Node>]>),
}

impl LocaleSortKey {
    /**
     * The locale sort key of the values of `ty` under the collation `locale`, a name
     * as `COLLATE 'locale'` gives it (`de`, `sv-u-kn`).
     *
     * `ty` is supported as the engine supports a collation: a `String`, a `Nullable`,
     * `LowCardinality`, or `Array` of a supported type, or a `Tuple` with at least one
     * supported element (its other elements are keyed as they are).
     *
     * # Errors
     *
     * * The errors of [`LocaleCollator::new`] for `locale`
     *   (`UNSUPPORTED_COLLATION_LOCALE`, `UNSUPPORTED_FEATURE`), before the type is
     *   looked at.
     * * `BAD_COLLATION` - `ty` is not supported: `FixedString`, a number, `Enum`,
     *   `Map`, `Variant`, `Dynamic`, `JSON`, `Nothing`, `Array(Nothing)`, ...
     */
    pub fn new(locale: &str, ty: &DataType) -> Result<LocaleSortKey> {
        let collator = LocaleCollator::new(locale)?;
        let (node, return_type) = node(ty).ok_or_else(|| bad_collation(ty))?;
        Ok(LocaleSortKey {
            collator: Arc::new(collator),
            node: Arc::new(node),
            return_type,
        })
    }

    /**
     * Check that a locale can key the values of `ty`: that [`LocaleSortKey::new`]
     * supports the type. The planner checks each element of a tuple an `ORDER BY` term
     * builds with it, since the engine sorts by such a tuple as by one term per element.
     *
     * # Errors
     *
     * `BAD_COLLATION` - `ty` is not supported, as for [`LocaleSortKey::new`].
     *
     * # Examples
     *
     * ```
     * use coordinator_functions::LocaleSortKey;
     * use coordinator_types::{DataType, ErrorCode};
     *
     * assert!(LocaleSortKey::check_type(&DataType::from_name("Tuple(String, Int64)").unwrap()).is_ok());
     * let e = LocaleSortKey::check_type(&DataType::Int64).unwrap_err();
     * assert_eq!(e.error_code(), ErrorCode::BadCollation);
     * ```
     */
    pub fn check_type(ty: &DataType) -> Result<()> {
        node(ty).map(drop).ok_or_else(|| bad_collation(ty))
    }

    /** The type of the keys: the keyed type with every `LowCardinality` taken off. */
    pub fn return_type(&self) -> &DataType {
        &self.return_type
    }

    /**
     * The key of `value`, a value of the keyed type.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a value that is not of the keyed type.
     */
    pub fn key(&self, value: &Value) -> Result<Value> {
        key(&self.collator, &self.node, value)
    }
}

/** The `BAD_COLLATION` error for `ty`, a type a locale cannot key. */
fn bad_collation(ty: &DataType) -> Error {
    Error::new(
        ErrorCode::BadCollation,
        format!(
            "Collations could be specified only for String, LowCardinality(String), Nullable(String) \
             or for Array or Tuple, containing them, not for {ty}"
        ),
    )
}

/** The [`Node`] of `ty` and the type of its keys, or `None` when a locale cannot key it. */
fn node(ty: &DataType) -> Option<(Node, DataType)> {
    match ty {
        DataType::String => Some((Node::String, DataType::String)),
        DataType::Nullable(inner) => {
            node(inner).map(|(n, t)| (Node::Nullable(Box::new(n)), DataType::Nullable(Arc::new(t))))
        }
        // A `LowCardinality` value is a value of its inner type.
        DataType::LowCardinality(inner) => node(inner),
        DataType::Array(element) => {
            node(element).map(|(n, t)| (Node::Array(Box::new(n)), DataType::array(t)))
        }
        DataType::Tuple(def) => {
            let keyed: Vec<Option<(Node, DataType)>> = def.elements.iter().map(node).collect();
            if keyed.iter().all(Option::is_none) {
                return None;
            }
            let mut nodes = Vec::with_capacity(keyed.len());
            let mut elements = Vec::with_capacity(keyed.len());
            for (k, t) in keyed.into_iter().zip(def.elements.iter()) {
                match k {
                    Some((n, kt)) => {
                        nodes.push(Some(n));
                        elements.push(kt);
                    }
                    None => {
                        nodes.push(None);
                        elements.push(t.clone());
                    }
                }
            }
            let def = TupleDef {
                elements: elements.into(),
                names: def.names.clone(),
            };
            Some((Node::Tuple(nodes.into()), DataType::Tuple(Arc::new(def))))
        }
        _ => None,
    }
}

/** The key of `value` where `node` says its strings are. */
fn key(collator: &LocaleCollator, node: &Node, value: &Value) -> Result<Value> {
    match (node, value) {
        (Node::String, Value::String(s)) => {
            // A key is about one and a half times as long as its string.
            let mut k = Vec::with_capacity(s.len() * 2 + 8);
            collator.write_sort_key(s, &mut k);
            Ok(Value::String(k.into_boxed_slice()))
        }
        (Node::Nullable(_), Value::Null) => Ok(Value::Null),
        (Node::Nullable(inner), v) => key(collator, inner, v),
        (Node::Array(element), Value::Array(items)) => Ok(Value::Array(
            items
                .iter()
                .map(|v| key(collator, element, v))
                .collect::<Result<_>>()?,
        )),
        (Node::Tuple(elements), Value::Tuple(items)) if elements.len() == items.len() => {
            Ok(Value::Tuple(
                elements
                    .iter()
                    .zip(items.iter())
                    .map(|(n, v)| match n {
                        Some(n) => key(collator, n, v),
                        None => Ok(v.clone()),
                    })
                    .collect::<Result<_>>()?,
            ))
        }
        (_, other) => Err(Error::internal(format!(
            "a value of the type a locale sort key keys was expected, not {other:?}"
        ))),
    }
}

/** As a function of its one argument: the argument's locale sort key. */
impl ScalarFunction for LocaleSortKey {
    fn bind(&self, _: &str, args: &[ArgType<'_>], _: Collation) -> Result<BoundScalar> {
        if args.len() != 1 {
            return Err(Error::internal(format!(
                "the locale sort key takes one argument, not {}",
                args.len()
            )));
        }
        let kernel = LocaleSortKeyKernel {
            collator: Arc::clone(&self.collator),
            node: Arc::clone(&self.node),
        };
        Ok(BoundScalar {
            return_type: self.return_type.clone(),
            kernel: Arc::new(kernel),
        })
    }
}

/** The kernel of a [`LocaleSortKey`]: the key of its argument. */
#[derive(Debug)]
struct LocaleSortKeyKernel {
    /** The collator of the locale. */
    collator: Arc<LocaleCollator>,
    /** Where the strings are in a value of the keyed type. */
    node: Arc<Node>,
}

impl ScalarKernel for LocaleSortKeyKernel {
    fn call(&self, args: &[Value], _: &mut dyn FnContext) -> Result<Value> {
        key(&self.collator, &self.node, &args[0])
    }
}

#[cfg(test)]
mod tests {
    use super::LocaleSortKey;
    use coordinator_types::{DataType, ErrorCode, Value};

    fn ty(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    fn s(text: &str) -> Value {
        Value::String(text.as_bytes().into())
    }

    #[test]
    fn the_supported_types_are_strings_and_what_holds_them() {
        for (name, keys) in [
            ("String", "String"),
            ("Nullable(String)", "Nullable(String)"),
            ("LowCardinality(Nullable(String))", "Nullable(String)"),
            (
                "Array(Array(LowCardinality(String)))",
                "Array(Array(String))",
            ),
            (
                "Tuple(a UInt8, b LowCardinality(String))",
                "Tuple(a UInt8, b String)",
            ),
            (
                "Tuple(UInt8, Tuple(String, Int8))",
                "Tuple(UInt8, Tuple(String, Int8))",
            ),
            ("Array(Tuple(String, UInt8))", "Array(Tuple(String, UInt8))"),
        ] {
            assert_eq!(
                LocaleSortKey::new("de", &ty(name))
                    .unwrap()
                    .return_type()
                    .to_string(),
                keys,
                "{name}"
            );
        }
        for name in [
            "UInt8",
            "FixedString(2)",
            "Enum8('a' = 1)",
            "Map(String, String)",
            "Nullable(Nothing)",
            "Array(Nothing)",
            "Tuple(UInt8, Array(Nothing))",
            "Variant(String, UInt8)",
            "Dynamic",
            "JSON",
            "UUID",
        ] {
            let e = LocaleSortKey::new("de", &ty(name)).unwrap_err();
            assert_eq!(e.error_code(), ErrorCode::BadCollation, "{name}");
        }
    }

    #[test]
    fn the_locale_is_checked_before_the_type() {
        let e = LocaleSortKey::new("xx", &DataType::UInt8).unwrap_err();
        assert_eq!(e.error_code(), ErrorCode::UnsupportedCollationLocale);
    }

    #[test]
    fn only_the_strings_are_keyed() {
        let k = LocaleSortKey::new("sv", &ty("Tuple(Nullable(String), UInt8)")).unwrap();
        let key = |v: Value, n: u64| k.key(&Value::Tuple([v, Value::UInt64(n)].into())).unwrap();
        // NULL stays NULL, and the number stays the number.
        assert_eq!(
            key(Value::Null, 7),
            Value::Tuple([Value::Null, Value::UInt64(7)].into())
        );
        let Value::Tuple(items) = key(s("ä"), 1) else {
            panic!()
        };
        assert_eq!(items[1], Value::UInt64(1));
        // The string's key orders it as Swedish does: `ä` after `z`.
        let (Value::String(a), Value::Tuple(z)) = (&items[0], key(s("z"), 1)) else {
            panic!()
        };
        let Value::String(z) = &z[0] else { panic!() };
        assert!(a > z);
    }
}
