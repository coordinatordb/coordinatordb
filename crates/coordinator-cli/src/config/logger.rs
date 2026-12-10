/*! `<logger>` XML configuration type and parser. */

use super::{DEFAULT_COUNT, DEFAULT_SIZE, File, name, parse_count, parse_size};
use crate::CliResult;
use crate::log::Level;
use roxmltree::Node;
use std::path::PathBuf;

/**
 * `<logger>`: which records the server writes to its log files, where, and how the
 * files rotate (see `log::init`). The console gets every record whatever these
 * options say.
 */
#[derive(Debug, PartialEq)]
pub struct LoggerConfig {
    /**
     * `<level>`: the least important level written to the files, from `fatal`
     * (Fatal only) to `debug` (everything, the default). `None` is `none`: no file is
     * opened or written.
     */
    pub level: Option<Level>,
    /**
     * `<log>`: the file that gets every record the level lets through. `None` when
     * the option is left out: no such file is written.
     */
    pub log: Option<PathBuf>,
    /**
     * `<errorlog>`: the file that gets only the `Error` and `Fatal` records the level
     * lets through; they reach `log` as well. `None` when the option is left out.
     */
    pub errorlog: Option<PathBuf>,
    /** `<size>`: the size in bytes at which a file rotates, at least 1. */
    pub size: u64,
    /** `<count>`: the most archives kept per file (`.1` is the newest); 0 keeps none. */
    pub count: usize,
}

impl Default for LoggerConfig {
    /** Debug level, no files, [`DEFAULT_SIZE`], [`DEFAULT_COUNT`]. */
    fn default() -> Self {
        Self {
            level: Some(Level::Debug),
            log: None,
            errorlog: None,
            size: DEFAULT_SIZE,
            count: DEFAULT_COUNT,
        }
    }
}

impl<'a, 'input> File<'a, 'input> {
    /** Validate the `<logger>` element and build its [`LoggerConfig`]. */
    pub(super) fn logger(&self, logger: Node<'a, 'input>) -> CliResult<LoggerConfig> {
        self.no_attributes(logger)?;
        let mut config = LoggerConfig::default();
        let mut seen = [false; 5];
        for option in self.elements(logger)? {
            let slot = match option.tag_name().name() {
                "level" => 0,
                "log" => 1,
                "errorlog" => 2,
                "size" => 3,
                "count" => 4,
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown option <{}> in <logger>", name(option)),
                    ));
                }
            };
            if std::mem::replace(&mut seen[slot], true) {
                return Err(self.invalid(option, format_args!("<{}> is repeated", name(option))));
            }
            let value = self.value(option)?;
            match slot {
                0 => {
                    config.level = parse_level(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<level> must be none, fatal, error, warning, information, or debug, not \"{value}\""
                            ),
                        )
                    })?;
                }
                1 => config.log = Some(self.file_path(option, value)?),
                2 => config.errorlog = Some(self.file_path(option, value)?),
                3 => {
                    config.size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<size> must be a positive byte count below 2^64 with an optional unit \
                                 (B, K, KB, KiB, M, MB, MiB, G, GB, GiB), not \"{value}\""
                            ),
                        )
                    })?;
                }
                _ => {
                    config.count = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<count> must be an integer from 0 to {}, not \"{value}\"",
                                usize::MAX
                            ),
                        )
                    })?;
                }
            }
        }
        Ok(config)
    }
}

pub(super) fn parse_level(value: &str) -> Option<Option<Level>> {
    match value {
        "none" => Some(None),
        "fatal" => Some(Some(Level::Fatal)),
        "error" => Some(Some(Level::Error)),
        "warning" => Some(Some(Level::Warning)),
        "information" => Some(Some(Level::Information)),
        "debug" => Some(Some(Level::Debug)),
        _ => None,
    }
}
