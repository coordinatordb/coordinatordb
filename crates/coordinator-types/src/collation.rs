/*!
 * Text collation handles: raw byte ordering ([`Collation::Binary`]) and interned ICU
 * locale collations ([`Collation::Locale`]).
 *
 * `coordinator-types` stays free of embedded ICU data by storing registered collators
 * behind [`TextCollator`]; `coordinator-collation` validates and interns locales on first
 * use. Hot comparisons and sort-key writes use a thread-local collator cache and scratch
 * buffers so steady-state locale comparisons take zero locks and zero heap allocations.
 */

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::{Arc, OnceLock, RwLock};

use crate::Result;

/** A compiled locale collator registered with the process-global collation table. */
pub trait TextCollator: Send + Sync {
    /** The locale name as originally declared (e.g. `"de"`, `"en-u-ks-level1"`). */
    fn name(&self) -> &str;
    /** Append the binary sort key of `bytes` to `out` (bytewise order matches locale order). */
    fn write_sort_key(&self, bytes: &[u8], out: &mut Vec<u8>);
}

/**
 * Ordering rule for text values.
 *
 * Fits in 4 bytes (`Copy + Eq + Hash`) via niche optimization on [`NonZeroU32`].
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Collation {
    /** Raw UTF-8 / bytewise lexicographical ordering (default). */
    #[default]
    Binary,
    /** Process-interned ICU locale collation handle. */
    Locale(NonZeroU32),
}

impl Collation {
    /** Whether this collation is the default raw byte ordering. */
    #[inline]
    pub const fn is_binary(self) -> bool {
        matches!(self, Collation::Binary)
    }
}

#[derive(Default)]
struct CollationRegistry {
    by_name: HashMap<String, NonZeroU32>,
    collators: Vec<Arc<dyn TextCollator>>,
}

static REGISTRY: OnceLock<RwLock<CollationRegistry>> = OnceLock::new();

fn registry() -> &'static RwLock<CollationRegistry> {
    REGISTRY.get_or_init(|| RwLock::new(CollationRegistry::default()))
}

thread_local! {
    static TL_CACHE: RefCell<Option<(NonZeroU32, Arc<dyn TextCollator>)>> = const { RefCell::new(None) };
    static TL_SCRATCH: RefCell<(Vec<u8>, Vec<u8>)> = const { RefCell::new((Vec::new(), Vec::new())) };
}

/**
 * Look up an already-interned collation by `name`, or construct and register it via
 * `build` on first sight.
 *
 * # Errors
 *
 * Propagates any validation error returned by `build` (e.g. `UNSUPPORTED_COLLATION_LOCALE`).
 */
pub fn intern_collator<F>(name: &str, build: F) -> Result<Collation>
where
    F: FnOnce(&str) -> Result<Arc<dyn TextCollator>>,
{
    if let Ok(guard) = registry().read()
        && let Some(&id) = guard.by_name.get(name)
    {
        return Ok(Collation::Locale(id));
    }
    let collator = build(name)?;
    let mut guard = registry()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(&id) = guard.by_name.get(name) {
        return Ok(Collation::Locale(id));
    }
    guard.collators.push(collator);
    let id = NonZeroU32::new(guard.collators.len() as u32).expect("collation id non-zero");
    guard.by_name.insert(name.to_owned(), id);
    Ok(Collation::Locale(id))
}

#[inline]
fn with_collator<R>(id: NonZeroU32, f: impl FnOnce(&dyn TextCollator) -> R) -> R {
    TL_CACHE.with(|cache| {
        let mut slot = cache.borrow_mut();
        if let Some((cached_id, ref collator)) = *slot
            && cached_id == id
        {
            return f(collator.as_ref());
        }
        let collator = {
            let guard = registry()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Arc::clone(&guard.collators[(id.get() - 1) as usize])
        };
        let res = f(collator.as_ref());
        *slot = Some((id, collator));
        res
    })
}

/** Return the locale name of a non-binary collation, or `None` for [`Collation::Binary`]. */
pub fn collation_name(collation: Collation) -> Option<String> {
    match collation {
        Collation::Binary => None,
        Collation::Locale(id) => Some(with_collator(id, |c| c.name().to_owned())),
    }
}

/** Append the canonical sort key of `bytes` under `collation` into `out`. */
#[inline]
pub fn write_sort_key(bytes: &[u8], collation: Collation, out: &mut Vec<u8>) {
    match collation {
        Collation::Binary => out.extend_from_slice(bytes),
        Collation::Locale(id) => with_collator(id, |c| c.write_sort_key(bytes, out)),
    }
}

/** Compute an owned canonical sort key for `bytes` under `collation`. */
pub fn sort_key_bytes(bytes: &[u8], collation: Collation) -> Box<[u8]> {
    match collation {
        Collation::Binary => bytes.into(),
        Collation::Locale(id) => {
            let mut out = Vec::with_capacity(bytes.len() * 2 + 8);
            with_collator(id, |c| c.write_sort_key(bytes, &mut out));
            out.into_boxed_slice()
        }
    }
}

/** Compare complete UTF-8 strings under `collation`. */
#[inline]
pub fn compare_text(left: &str, right: &str, collation: Collation) -> Ordering {
    compare_bytes(left.as_bytes(), right.as_bytes(), collation)
}

/** Compare complete byte sequences under `collation`. */
#[inline]
pub fn compare_bytes(left: &[u8], right: &[u8], collation: Collation) -> Ordering {
    match collation {
        Collation::Binary => left.cmp(right),
        Collation::Locale(id) => {
            if left == right {
                return Ordering::Equal;
            }
            with_collator(id, |c| {
                TL_SCRATCH.with(|scratch| {
                    let mut bufs = scratch.borrow_mut();
                    let (ref mut a, ref mut b) = *bufs;
                    a.clear();
                    b.clear();
                    c.write_sort_key(left, a);
                    c.write_sort_key(right, b);
                    a.as_slice().cmp(b.as_slice())
                })
            })
        }
    }
}

/** Compare raw `left` bytes against an already-computed `right_sort_key` under `collation`. */
#[inline]
pub fn compare_with_sort_key(
    raw_left: &[u8],
    right_sort_key: &[u8],
    collation: Collation,
) -> Ordering {
    match collation {
        Collation::Binary => raw_left.cmp(right_sort_key),
        Collation::Locale(id) => with_collator(id, |c| {
            TL_SCRATCH.with(|scratch| {
                let mut bufs = scratch.borrow_mut();
                let (ref mut a, _) = *bufs;
                a.clear();
                c.write_sort_key(raw_left, a);
                a.as_slice().cmp(right_sort_key)
            })
        }),
    }
}
