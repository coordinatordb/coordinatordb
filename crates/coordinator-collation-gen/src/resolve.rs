/*!
 * Which collation data a collation locale opens, as ICU 78 finds it: the bundle chain
 * of `ures_openNoDefault` (`uresbund.cpp`, open type `URES_OPEN_LOCALE_ROOT`) and the
 * lookups of `CollationLoader` (`ucol_res.cpp`).
 *
 * For each locale the generator records the default collation type and, for every
 * type the locale or a parent has, what the type opens: a tailoring binary, the root
 * collation, or nothing (a type without `%%CollationBin`, such as `private-kana`, on
 * which ICU fails). The fallback for a type no bundle has (`searchjl` to `search`,
 * then the default type, then `standard`) runs at run time over that map, since a name
 * may ask for any type.
 */

use std::collections::{BTreeMap, HashMap};

use crate::res::Bundle;

/** What a collation type of a locale opens. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target<'a> {
    /** The root collation: `standard` found in the root bundle. */
    Root,
    /** The `%%CollationBin` of the type's table: a tailoring with its data header. */
    Tailoring(&'a [u8]),
    /** A type table without `%%CollationBin`: ICU fails to open it. */
    NoData,
}

/** The collation data of one collation locale. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved<'a> {
    /** The default type, `collations/default` with fallback, else `standard`. */
    pub default_type: String,
    /** Every type the locale or a parent has, with what it opens, by type name. */
    pub types: BTreeMap<String, Target<'a>>,
}

/** One entry of ICU's bundle chain: a bundle, or a name with no bundle (a bogus entry). */
#[derive(Debug, Clone, Copy)]
struct Entry<'a> {
    /** The name of the bundle the entry is, after `%%ALIAS`. */
    name: &'a str,
    /** The bundle, `None` for a name without one. */
    bundle: Option<Bundle<'a>>,
}

/** The collation bundles of a release, `coll/<name>.res`, by name. */
pub struct Tree<'a> {
    bundles: HashMap<&'a str, Bundle<'a>>,
}

impl<'a> Tree<'a> {
    /** The tree of the bundles `bundles`, by name (`de`, `root`). */
    pub fn new(bundles: HashMap<&'a str, Bundle<'a>>) -> Tree<'a> {
        Tree { bundles }
    }

    /**
     * `init_entry`: the entry of `name`, following `%%ALIAS` to the bundle it names
     * (`iw` is `he`). A name without a bundle is a bogus entry under that name.
     *
     * # Errors
     *
     * Fails on an alias cycle.
     */
    fn entry(&self, name: &'a str) -> Result<Entry<'a>, String> {
        let mut name = if name.is_empty() { "root" } else { name };
        for _ in 0..16 {
            let Some((&key, &bundle)) = self.bundles.get_key_value(name) else {
                return Ok(Entry { name, bundle: None });
            };
            match bundle
                .get(bundle.root(), "%%ALIAS")
                .and_then(|r| bundle.string(r))
            {
                Some(alias) if !alias.is_empty() => {
                    let (&target, _) =
                        self.bundles.get_key_value(alias.as_str()).ok_or_else(|| {
                            format!("bundle {name} is an alias of {alias}, which does not exist")
                        })?;
                    name = target;
                }
                _ => {
                    return Ok(Entry {
                        name: key,
                        bundle: Some(bundle),
                    });
                }
            }
        }
        Err(format!("the aliases from {name} run in a cycle"))
    }

    /**
     * The bundle chain ICU opens for `locale`: its bundle, then its parents
     * (`loadParentsExceptRoot`: `%%Parent`, else the name with its last `_` subtag cut;
     * `%%ParentIsRoot` or a `%%Parent` of `root` ends the walk), then the root bundle.
     * Bogus entries stay in the chain; lookups skip them.
     *
     * # Errors
     *
     * Fails when `locale` has no bundle of its own: every collation locale has one,
     * which spares the generator ICU's default-script fallback of `findFirstExisting`.
     */
    fn chain(&self, locale: &'a str) -> Result<Vec<Entry<'a>>, String> {
        let first = self.entry(locale)?;
        if first.bundle.is_none() {
            return Err(format!("collation locale {locale} has no bundle"));
        }
        let mut chain = vec![first];
        let is_root = first.name == "root";
        let mut name = first.name.to_string();
        let chopped = chop(&mut name);
        if (chopped || may_have_parent(&name)) && !is_root {
            let mut t1 = first;
            loop {
                let own = |key: &str| t1.bundle.and_then(|b| b.get(b.root(), key).map(|r| (b, r)));
                if own("%%ParentIsRoot").is_some() {
                    break;
                }
                if let Some(parent) = own("%%Parent").and_then(|(b, r)| b.string(r))
                    && !parent.is_empty()
                {
                    name = parent;
                    if name == "root" {
                        break;
                    }
                }
                let key = self
                    .bundles
                    .get_key_value(name.as_str())
                    .map_or("", |(&k, _)| k);
                let t2 = if key.is_empty() {
                    Entry {
                        name: "",
                        bundle: None,
                    }
                } else {
                    self.entry(key)?
                };
                chain.push(t2);
                t1 = t2;
                if !(chop(&mut name) || may_have_parent(&name)) {
                    break;
                }
            }
        }
        if !is_root && chain.last().is_some_and(|e| e.name != "root") {
            chain.push(self.entry("root")?);
        }
        Ok(chain)
    }

    /**
     * Resolve the collation locale `locale` as `CollationLoader` does: the `collations`
     * table along the chain (`getFallbackData`), the default type from
     * `collations/default` from there on (`ures_getByKeyWithFallback`), and each type
     * from there on.
     *
     * # Errors
     *
     * Fails when `locale` has no bundle, no bundle of its chain has `collations`, a
     * resource is an alias, or a default type is not a string.
     */
    pub fn resolve(&self, locale: &'a str) -> Result<Resolved<'a>, String> {
        let chain: Vec<(&str, Bundle<'a>)> = self
            .chain(locale)?
            .into_iter()
            .filter_map(|e| e.bundle.map(|b| (e.name, b)))
            .collect();
        let start = chain
            .iter()
            .position(|(_, b)| b.get(b.root(), "collations").is_some())
            .ok_or_else(|| format!("no bundle of {locale} has collations"))?;
        let tables: Vec<(&str, Bundle<'a>, u32)> = chain[start..]
            .iter()
            .filter_map(|&(name, b)| b.get(b.root(), "collations").map(|t| (name, b, t)))
            .collect();
        let mut default_type = None;
        let mut types = BTreeMap::new();
        for &(name, bundle, table) in &tables {
            if Bundle::is_alias(table) {
                return Err(format!("collations of {name} is an alias"));
            }
            let items = bundle
                .table(table)
                .ok_or_else(|| format!("collations of {name} is no table"))?;
            for (key, value) in items {
                if Bundle::is_alias(value) {
                    return Err(format!("collations/{key} of {name} is an alias"));
                }
                if key == "default" {
                    let s = bundle
                        .string(value)
                        .ok_or_else(|| format!("collations/default of {name} is no string"))?;
                    default_type.get_or_insert(s);
                    continue;
                }
                if types.contains_key(key) {
                    continue;
                }
                // `loadFromCollations`: `standard` found in the root bundle is the root
                // collator; any other type is its table's binary, which
                // `loadFromData` takes from the table itself, without fallback.
                let target = if name == "root" && key == "standard" {
                    Target::Root
                } else {
                    match bundle.get(value, "%%CollationBin") {
                        Some(bin) => {
                            Target::Tailoring(bundle.binary(bin).ok_or_else(|| {
                                format!("{name} {key} %%CollationBin is no binary")
                            })?)
                        }
                        None if bundle.table(value).is_some() => Target::NoData,
                        None => return Err(format!("collations/{key} of {name} is no table")),
                    }
                };
                types.insert(key.to_string(), target);
            }
        }
        // `loadFromBundle` takes a default of 1 to 15 characters, else `standard`.
        let default_type = default_type
            .filter(|s| (1..16).contains(&s.len()))
            .unwrap_or_else(|| "standard".into());
        Ok(Resolved {
            default_type,
            types,
        })
    }
}

/** `chopLocale`: cut `name` at its last `_`; whether there was one. */
fn chop(name: &mut String) -> bool {
    match name.rfind('_') {
        Some(at) => {
            name.truncate(at);
            true
        }
        None => false,
    }
}

/** `mayHaveParent`: a name without `_` that still has a parent, `nb` or `nn`. */
fn may_have_parent(name: &str) -> bool {
    !name.is_empty() && "nb nn".contains(name)
}

#[cfg(test)]
mod tests {
    use super::{chop, may_have_parent};

    #[test]
    fn a_name_is_chopped_at_its_last_subtag() {
        let mut name = "sr_Latn_RS".to_string();
        assert!(chop(&mut name));
        assert_eq!(name, "sr_Latn");
        assert!(chop(&mut name));
        assert!(!chop(&mut name));
        assert_eq!(name, "sr");
        assert!(
            may_have_parent("nb")
                && may_have_parent("nn")
                && !may_have_parent("no")
                && !may_have_parent("")
        );
    }
}
