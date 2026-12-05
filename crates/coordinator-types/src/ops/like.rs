/*!
 * `like` and `notLike` over values: the haystack a pattern is matched
 * against, read from a value of each haystack type the functions take, with the wrapper
 * rules of a [`Dispatch`] around it.
 *
 * A `String` or `FixedString` haystack is its bytes (a `FixedString`'s trailing zero
 * bytes included) and an `Enum` haystack the name of its element. Over a `Variant` or a
 * `Dynamic` haystack each row reads the type its value holds, and a row holding another
 * type fails with `ILLEGAL_TYPE_OF_ARGUMENT`. The matching itself
 * (`%`, `_` and `ESCAPE`) is the caller's.
 */

use std::sync::Arc;

use super::dispatch::{Dispatch, KernelSource};
use crate::datatype::{like, like_name};
use crate::{ArgType, DataType, EnumDef, FunctionDefaults, Result, Value};

/**
 * `like` (or `notLike`, `negated`) as a [`KernelSource`]: a [`Dispatch`] over it reads
 * the haystack of every haystack type the function takes.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, DataType, LikeSource, Value};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (d, p) = (t("Dynamic"), t("String"));
 * let like = LikeSource::dispatch(false, ArgType::column(&d), ArgType::constant(&p)).unwrap();
 * assert_eq!(like.result_type().to_string(), "Nullable(UInt8)");
 * let starts = |h: &[u8], p: &[u8]| Ok(h.starts_with(&p[..p.len() - 1]));
 * let held = |ty: &str, v: Value| Value::Dynamic(Box::new((t(ty), v)));
 * let a = like.apply(&[held("String", Value::string("704-1")), Value::string("704%")], starts).unwrap();
 * assert_eq!(a, Value::UInt64(1));
 * // A row holding a type `like` does not take fails.
 * assert!(like.apply(&[held("UInt8", Value::UInt64(5)), Value::string("704%")], starts).is_err());
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LikeSource {
    /** `true` for `notLike`. */
    pub negated: bool,
}

/** How a [`LikeSource`] kernel reads the haystack of one plain type. */
#[derive(Debug, Clone)]
pub enum LikeHaystack {
    /** A `String` or `FixedString`: its bytes. */
    Bytes,
    /** An `Enum`: the name of its element. */
    Enum(Arc<EnumDef>),
}

impl LikeSource {
    /**
     * `haystack [NOT] LIKE pattern` planned with the default rules: a `Nullable`
     * argument makes the result `Nullable`, a `Dynamic` haystack gives `Nullable(UInt8)`.
     *
     * # Errors
     *
     * The errors of [`like_result_type`](crate::like_result_type) for the types.
     */
    pub fn dispatch(
        negated: bool,
        haystack: ArgType<'_>,
        pattern: ArgType<'_>,
    ) -> Result<Dispatch<LikeSource>> {
        Dispatch::new(
            LikeSource { negated },
            like_name(negated),
            FunctionDefaults::fixed(DataType::UInt8),
            &[haystack, pattern],
        )
    }
}

impl KernelSource for LikeSource {
    type Kernel = LikeHaystack;

    fn build(&self, args: &[DataType]) -> Result<(LikeHaystack, DataType)> {
        let result = like(like_name(self.negated), args)?;
        let haystack = match &args[0] {
            DataType::Enum8(def) | DataType::Enum16(def) => LikeHaystack::Enum(def.clone()),
            _ => LikeHaystack::Bytes,
        };
        Ok((haystack, result))
    }
}

impl Dispatch<LikeSource> {
    /**
     * The function over `args`, a haystack and a pattern value of the planned types:
     * `matches(haystack, pattern)` decides whether the haystack matches, and the result
     * is `UInt64(1)` or `UInt64(0)` (the other way round for `notLike`), or NULL.
     *
     * # Errors
     *
     * Whatever `matches` returns; `ILLEGAL_TYPE_OF_ARGUMENT` for a `Variant` or
     * `Dynamic` row that holds a type the function does not take.
     */
    pub fn apply(
        &self,
        args: &[Value],
        mut matches: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<Value> {
        let negated = self.source().negated;
        self.eval(args, |haystack, values| {
            let pattern = values[1].as_bytes().unwrap_or_default();
            let matched = match haystack {
                LikeHaystack::Bytes => matches(values[0].as_bytes().unwrap_or_default(), pattern)?,
                LikeHaystack::Enum(def) => {
                    let name = values[0]
                        .as_i64()
                        .and_then(|n| i16::try_from(n).ok())
                        .and_then(|n| def.name_of(n));
                    matches(name.unwrap_or_default().as_bytes(), pattern)?
                }
            };
            Ok(Value::UInt64(u64::from(matched != negated)))
        })
    }
}
