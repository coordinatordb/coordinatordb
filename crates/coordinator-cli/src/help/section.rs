/*!
 * The sections of the manual, like the numbered sections of `man`.
 *
 * This file is compiled twice: as `help::section` in the executable, and by
 * `build.rs`, which reads the pages of each section from `help/<directory>/` and
 * checks them against [`Section::required_headings`]. Keeping one definition makes
 * a new section a single change here plus its directory. It must stay plain `std`
 * code with no `crate::` paths, since the build script has no crate around it.
 */

/** A section of the manual: a group of pages with its own directory and label. */
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Section {
    /** Commands of the console itself: `help`, `exit`, `import`. */
    Console,
    /** SQL statements: `SELECT`, `CREATE TABLE`, ... */
    Statement,
}

impl Section {
    /** Every section, in the order the index lists them. */
    pub const ALL: [Section; 2] = [Section::Console, Section::Statement];

    /**
     * The directory under `crates/coordinator-cli/help/` that holds the section's
     * page sources.
     */
    pub const fn directory(self) -> &'static str {
        match self {
            Section::Console => "console",
            Section::Statement => "sql",
        }
    }

    /**
     * The label in page references, as the section number in `ls(1)`:
     *
     * # Examples
     *
     * That's life, folks! =)
     *
     * ```text
     * SELECT(sql), help(console)
     * ```
     */
    pub const fn label(self) -> &'static str {
        match self {
            Section::Console => "console",
            Section::Statement => "sql",
        }
    }

    /** The heading of the section in the index. */
    pub const fn title(self) -> &'static str {
        match self {
            Section::Console => "Console commands",
            Section::Statement => "SQL statements",
        }
    }

    /**
     * The body headings every page of the section must have, in this order. Other
     * headings may come between them. An SQL page needs `EXAMPLES`, since the unit
     * tests parse every example with the engine's parser.
     */
    pub const fn required_headings(self) -> &'static [&'static str] {
        match self {
            Section::Console => &["SYNOPSIS", "DESCRIPTION"],
            Section::Statement => &["SYNOPSIS", "DESCRIPTION", "EXAMPLES"],
        }
    }
}
