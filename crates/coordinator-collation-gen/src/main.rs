/*!
 * `coordinator-collation-gen`: writes the collation data of `coordinator-collation`
 * from ICU's binary data, so the crate sorts with exactly the tables the engine's
 * ICU4C sorts with.
 *
 * It reads three files of the ICU sources (`icu4c-<version>-sources.tgz`,
 * `icu/source/data/in/`): the common data file `icudt<major>l.dat` (the root collation
 * `coll/ucadata.icu` and the collation bundles `coll/<locale>.res`), the NFC data `nfc.nrm`
 * (which ICU builds into the library rather than the common data file), and the
 * property names `pnames.icu`. It writes the blob (see [`write`]) and the Script name
 * table `scripts.rs`.
 *
 * Usage:
 *
 * ```text
 * coordinator-collation-gen --icu-version 78.1 --dat icudt78l.dat --nfc nfc.nrm \
 *     --pnames pnames.icu --locales locales.txt --blob collation.bin --scripts scripts.rs
 * ```
 *
 * `locales.txt` lists the collation locales, one per line; each must have a collation bundle of its own.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod dat;
mod pnames;
mod res;
mod resolve;
mod write;

use std::collections::HashMap;
use std::process::ExitCode;

/** The command line, one value per flag. */
struct Args {
    icu_version: String,
    dat: String,
    nfc: String,
    pnames: String,
    locales: String,
    blob: String,
    scripts: String,
}

/**
 * Read the command line `args` (without the program name).
 *
 * # Errors
 *
 * Fails on an unknown flag, a flag without a value, or a missing flag.
 */
fn parse_args(args: &[String]) -> Result<Args, String> {
    let mut values: HashMap<&str, String> = HashMap::new();
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let key = match flag.as_str() {
            "--icu-version" | "--dat" | "--nfc" | "--pnames" | "--locales" | "--blob"
            | "--scripts" => &flag[2..],
            other => return Err(format!("unknown argument {other}")),
        };
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        values.insert(key, value.clone());
    }
    let mut take = |key: &str| {
        values
            .remove(key)
            .ok_or_else(|| format!("--{key} is missing"))
    };
    Ok(Args {
        icu_version: take("icu-version")?,
        dat: take("dat")?,
        nfc: take("nfc")?,
        pnames: take("pnames")?,
        locales: take("locales")?,
        blob: take("blob")?,
        scripts: take("scripts")?,
    })
}

/** Read the file `path`, naming it on failure. */
fn read(path: &str) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| format!("{path}: {e}"))
}

/**
 * Check that `item` is collation data ICU 78's `CollationDataReader` accepts (format
 * `UCol` 5), and return its payload.
 */
fn collation_payload<'a>(what: &str, item: &dat::Item<'a>) -> Result<&'a [u8], String> {
    if &item.format != b"UCol" || item.format_version[0] != 5 {
        return Err(format!("{what} is not collation data of format UCol 5"));
    }
    Ok(item.payload)
}

/** The UCA version of collation data of version `v`, as `CollationTailoring::getUCAVersion`. */
fn uca_version(v: [u8; 4]) -> u32 {
    (u32::from(v[1]) << 4) | (u32::from(v[2]) >> 6)
}

/**
 * Generate the outputs for `args`.
 *
 * # Errors
 *
 * Fails when an input is missing or malformed, a collation locale has no bundle, or a
 * tailoring was built for another UCA version than the root collation.
 */
fn run(args: &Args) -> Result<(), String> {
    let icu_version = {
        let mut v = [0u8; 4];
        for (i, part) in args.icu_version.split('.').enumerate() {
            *v.get_mut(i).ok_or("--icu-version has more than 4 parts")? = part
                .parse()
                .map_err(|_| format!("--icu-version {} is no version", args.icu_version))?;
        }
        v
    };
    let dat_bytes = read(&args.dat)?;
    let items = dat::common_data(&dat_bytes)?;
    let prefix = items
        .first()
        .and_then(|(name, _)| name.split_once('/'))
        .map(|(p, _)| format!("{p}/coll/"))
        .ok_or("the common data file has no items")?;

    let mut root = None;
    let mut bundles = HashMap::new();
    for &(name, bytes) in &items {
        let Some(file) = name.strip_prefix(prefix.as_str()) else {
            continue;
        };
        if file == "ucadata.icu" {
            root = Some(dat::item(bytes)?);
        } else if let Some(locale) = file.strip_suffix(".res") {
            let item = dat::item(bytes)?;
            if &item.format != b"ResB" || !matches!(item.format_version[0], 2 | 3) {
                return Err(format!(
                    "{name} is not a resource bundle of format ResB 2 or 3"
                ));
            }
            bundles.insert(
                locale,
                res::Bundle::new(item.payload).map_err(|e| format!("{name}: {e}"))?,
            );
        }
    }
    let root = root.ok_or_else(|| format!("the common data file has no {prefix}ucadata.icu"))?;
    let root_payload = collation_payload("ucadata.icu", &root)?;
    let tree = resolve::Tree::new(bundles);

    let nfc_bytes = read(&args.nfc)?;
    let nfc = dat::item(&nfc_bytes)?;
    if &nfc.format != b"Nrm2" || !matches!(nfc.format_version[0], 4 | 5) {
        return Err("nfc.nrm is not normalization data of format Nrm2 4 or 5".into());
    }

    let locale_text =
        String::from_utf8(read(&args.locales)?).map_err(|_| "the locale list is not UTF-8")?;
    let mut locales = Vec::new();
    for locale in locale_text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let mut resolved = tree.resolve(locale).map_err(|e| format!("{locale}: {e}"))?;
        for (type_name, target) in resolved.types.iter_mut() {
            if let resolve::Target::Tailoring(bytes) = *target {
                let item = dat::item(bytes).map_err(|e| format!("{locale} {type_name}: {e}"))?;
                let payload = collation_payload(&format!("{locale} {type_name}"), &item)?;
                if uca_version(item.data_version) != uca_version(root.data_version) {
                    return Err(format!(
                        "{locale} {type_name} was built for another UCA version"
                    ));
                }
                *target = resolve::Target::Tailoring(payload);
            }
        }
        locales.push((locale, resolved));
    }
    for (locale, resolved) in &locales {
        let types: Vec<String> = resolved
            .types
            .iter()
            .map(|(t, target)| match target {
                resolve::Target::Root => format!("{t}=root"),
                resolve::Target::NoData => format!("{t}=none"),
                resolve::Target::Tailoring(b) => format!("{t}={}", b.len()),
            })
            .collect();
        eprintln!(
            "{locale}: default {}; {}",
            resolved.default_type,
            types.join(" ")
        );
    }

    let pnames_bytes = read(&args.pnames)?;
    let pnames = dat::item(&pnames_bytes)?;
    if &pnames.format != b"pnam" {
        return Err("pnames.icu is not property name data".into());
    }
    let names = pnames::script_names(pnames.payload)?;

    let inputs = write::Inputs {
        icu_version,
        uca_version: root.data_version,
        unicode_version: nfc.data_version,
        root: root_payload,
        nfc: nfc.payload,
        locales,
    };
    let blob = write::blob(&inputs);
    std::fs::write(&args.blob, &blob).map_err(|e| format!("{}: {e}", args.blob))?;
    std::fs::write(&args.scripts, write::scripts_rs(&names, &args.icu_version))
        .map_err(|e| format!("{}: {e}", args.scripts))?;
    eprintln!(
        "{}: {} bytes; {}: {} Script names",
        args.blob,
        blob.len(),
        args.scripts,
        names.len()
    );
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_args(&args).and_then(|a| run(&a)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("coordinator-collation-gen: {e}");
            ExitCode::FAILURE
        }
    }
}
