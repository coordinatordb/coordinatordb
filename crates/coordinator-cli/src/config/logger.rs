/*! `<logger>` XML configuration type and parser. */

use super::{DEFAULT_COUNT, DEFAULT_SIZE, File, name, parse_count, parse_size};
use crate::CliResult;
use crate::log::{Level, LogFormat};
use roxmltree::Node;
use std::path::PathBuf;

/**
 * `<logger>`: which records the server writes to `stderr` and its log files,
 * their encoding format, where files live, and how they rotate (see `log::init`).
 */
#[derive(Clone, Debug, PartialEq)]
pub struct LoggerConfig {
    /**
     * `<level>`: the least important level written to log files and, unless
     * `<console_level>` overrides it, to `stderr`. Ranges from `fatal` (Fatal only)
     * to `debug` (everything, the default). `None` is `none`: no files are opened or
     * written, and `stderr` is silenced unless `<console_level>` enables it.
     */
    pub level: Option<Level>,
    /**
     * `<console_level>`: optional override for the least important level written to
     * `stderr`. `None` means omitted (inherit `<level>`); `Some(None)` is `none`
     * (silence `stderr` while keeping file logging intact); `Some(Some(level))` sets
     * an explicit console threshold independent of `<level>`.
     */
    pub console_level: Option<Option<Level>>,
    /**
     * `<format>`: record encoding for both `stderr` and log files (`text` by default,
     * or `json` for single-line JSON Lines).
     */
    pub format: LogFormat,
    /**
     * `<log>`: the file that gets every record `<level>` lets through. `None` when
     * the option is left out: no such file is written.
     */
    pub log: Option<PathBuf>,
    /**
     * `<errorlog>`: the file that gets only the `Error` and `Fatal` records `<level>`
     * lets through; they reach `log` as well. `None` when the option is left out.
     */
    pub errorlog: Option<PathBuf>,
    /** `<size>`: the size in bytes at which a file rotates, at least 1. */
    pub size: u64,
    /** `<count>`: the most archives kept per file (`.1` is the newest); 0 keeps none. */
    pub count: usize,
}

impl LoggerConfig {
    /**
     * Effective minimum importance written to `stderr`: `<console_level>` when
     * explicitly configured, otherwise `<level>`.
     */
    pub fn effective_console_level(&self) -> Option<Level> {
        self.console_level.unwrap_or(self.level)
    }
}

impl Default for LoggerConfig {
    /** Debug level, console inheriting `<level>`, text format, no files, [`DEFAULT_SIZE`], [`DEFAULT_COUNT`]. */
    fn default() -> Self {
        Self {
            level: Some(Level::Debug),
            console_level: None,
            format: LogFormat::Text,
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
        let mut seen = [false; 7];
        for option in self.elements(logger)? {
            let slot = match option.tag_name().name() {
                "level" => 0,
                "console_level" => 1,
                "format" => 2,
                "log" => 3,
                "errorlog" => 4,
                "size" => 5,
                "count" => 6,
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
                1 => {
                    config.console_level = Some(parse_level(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<console_level> must be none, fatal, error, warning, information, or debug, not \"{value}\""
                            ),
                        )
                    })?);
                }
                2 => {
                    config.format = parse_format(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!("<format> must be text or json, not \"{value}\""),
                        )
                    })?;
                }
                3 => config.log = Some(self.file_path(option, value)?),
                4 => config.errorlog = Some(self.file_path(option, value)?),
                5 => {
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

pub(super) fn parse_format(value: &str) -> Option<LogFormat> {
    match value {
        "text" => Some(LogFormat::Text),
        "json" => Some(LogFormat::Json),
        _ => None,
    }
}
