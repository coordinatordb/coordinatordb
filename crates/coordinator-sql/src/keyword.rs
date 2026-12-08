/*!
 * Native SQL keyword classification. Keywords match without case sensitivity;
 * their original spelling remains in the source span. The parser accepts
 * nonstructural keywords as names and disambiguates joins and windows by position.
 */

/** Longest keyword is `CURRENT_TIMESTAMP` (17 bytes); anything longer is not a keyword. */
const MAX_KEYWORD_LEN: usize = 17;

/** One SQL keyword. Canonical spelling is uppercase (see [`Keyword::as_str`]). */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Keyword {
    /** `ABORT` */
    Abort,
    /** `ACTION` */
    Action,
    /** `ADD` */
    Add,
    /** `AFTER` */
    After,
    /** `ALL` */
    All,
    /** `ALWAYS` */
    Always,
    /** `ANALYZE` */
    Analyze,
    /** `AND` */
    And,
    /** `ANTI` */
    Anti,
    /** `AS` */
    As,
    /** `ASC` */
    Asc,
    /** `AUTOINCREMENT` */
    Autoincrement,
    /** `BEFORE` */
    Before,
    /** `BEGIN` */
    Begin,
    /** `BETWEEN` */
    Between,
    /** `BY` */
    By,
    /** `CASCADE` */
    Cascade,
    /** `CASE` */
    Case,
    /** `CAST` */
    Cast,
    /** `CHANGE` */
    Change,
    /** `CHECK` */
    Check,
    /** `COLLATE` */
    Collate,
    /** `COLUMN` */
    Column,
    /** `COMMIT` */
    Commit,
    /** `CONFLICT` */
    Conflict,
    /** `CONSTRAINT` */
    Constraint,
    /** `CREATE` */
    Create,
    /** `CROSS` */
    Cross,
    /** `CURRENT` */
    Current,
    /** `CURRENT_DATE` */
    CurrentDate,
    /** `CURRENT_TIMESTAMP` */
    CurrentTimestamp,
    /** `DATABASE` */
    Database,
    /** `DEFAULT` */
    Default,
    /** `DEFERRABLE` */
    Deferrable,
    /** `DEFERRED` */
    Deferred,
    /** `DELETE` */
    Delete,
    /** `DESC` */
    Desc,
    /** `DISTINCT` */
    Distinct,
    /** `DO` */
    Do,
    /** `DROP` */
    Drop,
    /** `EACH` */
    Each,
    /** `ELSE` */
    Else,
    /** `END` */
    End,
    /** `ESCAPE` */
    Escape,
    /** `EXCEPT` */
    Except,
    /** `EXCLUDE` */
    Exclude,
    /** `EXISTS` */
    Exists,
    /** `EXPLAIN` */
    Explain,
    /** `FAIL` */
    Fail,
    /** `FILTER` */
    Filter,
    /** `FIRST` */
    First,
    /** `FOLLOWING` */
    Following,
    /** `FOR` */
    For,
    /** `FOREIGN` */
    Foreign,
    /** `FROM` */
    From,
    /** `FULL` */
    Full,
    /** `GENERATED` */
    Generated,
    /** `GLOB` */
    Glob,
    /** `GROUP` */
    Group,
    /** `GROUPS` */
    Groups,
    /** `HAVING` */
    Having,
    /** `IF` */
    If,
    /** `IGNORE` */
    Ignore,
    /** `IMMEDIATE` */
    Immediate,
    /** `IN` */
    In,
    /** `INDEX` */
    Index,
    /** `INDEXED` */
    Indexed,
    /** `INITIALLY` */
    Initially,
    /** `INNER` */
    Inner,
    /** `INSERT` */
    Insert,
    /** `INSTEAD` */
    Instead,
    /** `INTERSECT` */
    Intersect,
    /** `INTO` */
    Into,
    /** `IS` */
    Is,
    /** `JOIN` */
    Join,
    /** `KEY` */
    Key,
    /** `LAST` */
    Last,
    /** `LEFT` */
    Left,
    /** `LIKE` */
    Like,
    /** `LIMIT` */
    Limit,
    /** `MATCH` */
    Match,
    /** `NATURAL` */
    Natural,
    /** `NO` */
    No,
    /** `NOT` */
    Not,
    /** `NOTHING` */
    Nothing,
    /** `NULL` */
    Null,
    /** `NULLS` */
    Nulls,
    /** `OF` */
    Of,
    /** `OFFSET` */
    Offset,
    /** `ON` */
    On,
    /** `OR` */
    Or,
    /** `ORDER` */
    Order,
    /** `OTHERS` */
    Others,
    /** `OUTER` */
    Outer,
    /** `OVER` */
    Over,
    /** `PARTITION` */
    Partition,
    /** `PLAN` */
    Plan,
    /** `PRECEDING` */
    Preceding,
    /** `PRIMARY` */
    Primary,
    /** `QUERY` */
    Query,
    /** `RANGE` */
    Range,
    /** `REALIZED` */
    Realized,
    /** `RECURSIVE` */
    Recursive,
    /** `REFERENCES` */
    References,
    /** `REGEXP` */
    Regexp,
    /** `REINDEX` */
    Reindex,
    /** `RENAME` */
    Rename,
    /** `REPLACE` */
    Replace,
    /** `RESTRICT` */
    Restrict,
    /** `RETURNING` */
    Returning,
    /** `RIGHT` */
    Right,
    /** `ROLLBACK` */
    Rollback,
    /** `ROW` */
    Row,
    /** `ROWS` */
    Rows,
    /** `SELECT` */
    Select,
    /** `SEMI` */
    Semi,
    /** `SET` */
    Set,
    /** `TABLE` */
    Table,
    /** `TEMP` */
    Temp,
    /** `TEMPORARY` */
    Temporary,
    /** `THEN` */
    Then,
    /** `TIES` */
    Ties,
    /** `TO` */
    To,
    /** `TRANSACTION` */
    Transaction,
    /** `TRIGGER` */
    Trigger,
    /** `UNBOUNDED` */
    Unbounded,
    /** `UNION` */
    Union,
    /** `UNIQUE` */
    Unique,
    /** `UPDATE` */
    Update,
    /** `USING` */
    Using,
    /** `VACUUM` */
    Vacuum,
    /** `VALUES` */
    Values,
    /** `VIEW` */
    View,
    /** `VIRTUAL` */
    Virtual,
    /** `WHEN` */
    When,
    /** `WHERE` */
    Where,
    /** `WINDOW` */
    Window,
    /** `WITH` */
    With,
    /** `WITHOUT` */
    Without,
}

impl Keyword {
    /**
     * Every keyword, in alphabetical order of its canonical spelling: the list a caller
     * walks to enumerate the keyword table, for example to offer keywords as
     * completions in an interactive client.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::Keyword;
     *
     * assert_eq!(Keyword::ALL.len(), 139);
     * let with_sel: Vec<&str> = Keyword::ALL
     *     .iter()
     *     .map(|keyword| keyword.as_str())
     *     .filter(|spelling| spelling.starts_with("SEL"))
     *     .collect();
     * assert_eq!(with_sel, ["SELECT"]);
     * ```
     */
    pub const ALL: [Keyword; 139] = {
        use Keyword::*;
        [
            Abort,
            Action,
            Add,
            After,
            All,
            Always,
            Analyze,
            And,
            Anti,
            As,
            Asc,
            Autoincrement,
            Before,
            Begin,
            Between,
            By,
            Cascade,
            Case,
            Cast,
            Change,
            Check,
            Collate,
            Column,
            Commit,
            Conflict,
            Constraint,
            Create,
            Cross,
            Current,
            CurrentDate,
            CurrentTimestamp,
            Database,
            Default,
            Deferrable,
            Deferred,
            Delete,
            Desc,
            Distinct,
            Do,
            Drop,
            Each,
            Else,
            End,
            Escape,
            Except,
            Exclude,
            Exists,
            Explain,
            Fail,
            Filter,
            First,
            Following,
            For,
            Foreign,
            From,
            Full,
            Generated,
            Glob,
            Group,
            Groups,
            Having,
            If,
            Ignore,
            Immediate,
            In,
            Index,
            Indexed,
            Initially,
            Inner,
            Insert,
            Instead,
            Intersect,
            Into,
            Is,
            Join,
            Key,
            Last,
            Left,
            Like,
            Limit,
            Match,
            Natural,
            No,
            Not,
            Nothing,
            Null,
            Nulls,
            Of,
            Offset,
            On,
            Or,
            Order,
            Others,
            Outer,
            Over,
            Partition,
            Plan,
            Preceding,
            Primary,
            Query,
            Range,
            Realized,
            Recursive,
            References,
            Regexp,
            Reindex,
            Rename,
            Replace,
            Restrict,
            Returning,
            Right,
            Rollback,
            Row,
            Rows,
            Select,
            Semi,
            Set,
            Table,
            Temp,
            Temporary,
            Then,
            Ties,
            To,
            Transaction,
            Trigger,
            Unbounded,
            Union,
            Unique,
            Update,
            Using,
            Vacuum,
            Values,
            View,
            Virtual,
            When,
            Where,
            Window,
            With,
            Without,
        ]
    };

    /**
     * Canonical uppercase spelling of this keyword (`CurrentDate` is
     * `"CURRENT_DATE"`). [`Keyword::lookup`] maps it back to `self`.
     */
    pub fn as_str(self) -> &'static str {
        use Keyword::*;
        match self {
            Abort => "ABORT",
            Action => "ACTION",
            Add => "ADD",
            After => "AFTER",
            All => "ALL",
            Always => "ALWAYS",
            Analyze => "ANALYZE",
            And => "AND",
            Anti => "ANTI",
            As => "AS",
            Asc => "ASC",
            Autoincrement => "AUTOINCREMENT",
            Before => "BEFORE",
            Begin => "BEGIN",
            Between => "BETWEEN",
            By => "BY",
            Cascade => "CASCADE",
            Case => "CASE",
            Cast => "CAST",
            Change => "CHANGE",
            Check => "CHECK",
            Collate => "COLLATE",
            Column => "COLUMN",
            Commit => "COMMIT",
            Conflict => "CONFLICT",
            Constraint => "CONSTRAINT",
            Create => "CREATE",
            Cross => "CROSS",
            Current => "CURRENT",
            CurrentDate => "CURRENT_DATE",
            CurrentTimestamp => "CURRENT_TIMESTAMP",
            Database => "DATABASE",
            Default => "DEFAULT",
            Deferrable => "DEFERRABLE",
            Deferred => "DEFERRED",
            Delete => "DELETE",
            Desc => "DESC",
            Distinct => "DISTINCT",
            Do => "DO",
            Drop => "DROP",
            Each => "EACH",
            Else => "ELSE",
            End => "END",
            Escape => "ESCAPE",
            Except => "EXCEPT",
            Exclude => "EXCLUDE",
            Exists => "EXISTS",
            Explain => "EXPLAIN",
            Fail => "FAIL",
            Filter => "FILTER",
            First => "FIRST",
            Following => "FOLLOWING",
            For => "FOR",
            Foreign => "FOREIGN",
            From => "FROM",
            Full => "FULL",
            Generated => "GENERATED",
            Glob => "GLOB",
            Group => "GROUP",
            Groups => "GROUPS",
            Having => "HAVING",
            If => "IF",
            Ignore => "IGNORE",
            Immediate => "IMMEDIATE",
            In => "IN",
            Index => "INDEX",
            Indexed => "INDEXED",
            Initially => "INITIALLY",
            Inner => "INNER",
            Insert => "INSERT",
            Instead => "INSTEAD",
            Intersect => "INTERSECT",
            Into => "INTO",
            Is => "IS",
            Join => "JOIN",
            Key => "KEY",
            Last => "LAST",
            Left => "LEFT",
            Like => "LIKE",
            Limit => "LIMIT",
            Match => "MATCH",
            Natural => "NATURAL",
            No => "NO",
            Not => "NOT",
            Nothing => "NOTHING",
            Null => "NULL",
            Nulls => "NULLS",
            Of => "OF",
            Offset => "OFFSET",
            On => "ON",
            Or => "OR",
            Order => "ORDER",
            Others => "OTHERS",
            Outer => "OUTER",
            Over => "OVER",
            Partition => "PARTITION",
            Plan => "PLAN",
            Preceding => "PRECEDING",
            Primary => "PRIMARY",
            Query => "QUERY",
            Range => "RANGE",
            Realized => "REALIZED",
            Recursive => "RECURSIVE",
            References => "REFERENCES",
            Regexp => "REGEXP",
            Reindex => "REINDEX",
            Rename => "RENAME",
            Replace => "REPLACE",
            Restrict => "RESTRICT",
            Returning => "RETURNING",
            Right => "RIGHT",
            Rollback => "ROLLBACK",
            Row => "ROW",
            Rows => "ROWS",
            Select => "SELECT",
            Semi => "SEMI",
            Set => "SET",
            Table => "TABLE",
            Temp => "TEMP",
            Temporary => "TEMPORARY",
            Then => "THEN",
            Ties => "TIES",
            To => "TO",
            Transaction => "TRANSACTION",
            Trigger => "TRIGGER",
            Unbounded => "UNBOUNDED",
            Union => "UNION",
            Unique => "UNIQUE",
            Update => "UPDATE",
            Using => "USING",
            Vacuum => "VACUUM",
            Values => "VALUES",
            View => "VIEW",
            Virtual => "VIRTUAL",
            When => "WHEN",
            Where => "WHERE",
            Window => "WINDOW",
            With => "WITH",
            Without => "WITHOUT",
        }
    }

    /**
     * Look up a keyword by (case-insensitive) spelling.
     *
     * Every keyword is ASCII and at most 17 bytes (`MAX_KEYWORD_LEN`), so the text is
     * uppercased into a fixed stack buffer and any longer or non-ASCII text is
     * rejected early. Nothing is allocated on this hot tokenizer path.
     *
     * # Returns
     *
     * The keyword, or `None` if the text is not one (an ordinary identifier).
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::Keyword;
     *
     * assert_eq!(Keyword::lookup("select"), Some(Keyword::Select));
     * assert_eq!(Keyword::lookup("Current_Date"), Some(Keyword::CurrentDate));
     * assert_eq!(Keyword::lookup("users"), None);
     * assert_eq!(Keyword::CurrentDate.as_str(), "CURRENT_DATE");
     * ```
     */
    pub fn lookup(s: &str) -> Option<Keyword> {
        let bytes = s.as_bytes();
        if bytes.is_empty() || bytes.len() > MAX_KEYWORD_LEN {
            return None;
        }
        let mut buf = [0u8; MAX_KEYWORD_LEN];
        for (i, &b) in bytes.iter().enumerate() {
            // A non-ASCII byte can never be part of a keyword.
            if !b.is_ascii() {
                return None;
            }
            buf[i] = b.to_ascii_uppercase();
        }
        // Uppercased ASCII bytes are valid UTF-8, so this never fails; the checked
        // conversion keeps the function free of `unsafe`.
        let up = core::str::from_utf8(&buf[..bytes.len()]).ok()?;
        Self::from_upper(up)
    }

    /** Map an uppercase spelling to its keyword; `None` if `up` is not one. */
    fn from_upper(up: &str) -> Option<Keyword> {
        use Keyword::*;
        Some(match up {
            "ABORT" => Abort,
            "ACTION" => Action,
            "ADD" => Add,
            "AFTER" => After,
            "ALL" => All,
            "ALWAYS" => Always,
            "ANALYZE" => Analyze,
            "AND" => And,
            "ANTI" => Anti,
            "AS" => As,
            "ASC" => Asc,
            "AUTOINCREMENT" => Autoincrement,
            "BEFORE" => Before,
            "BEGIN" => Begin,
            "BETWEEN" => Between,
            "BY" => By,
            "CASCADE" => Cascade,
            "CASE" => Case,
            "CAST" => Cast,
            "CHANGE" => Change,
            "CHECK" => Check,
            "COLLATE" => Collate,
            "COLUMN" => Column,
            "COMMIT" => Commit,
            "CONFLICT" => Conflict,
            "CONSTRAINT" => Constraint,
            "CREATE" => Create,
            "CROSS" => Cross,
            "CURRENT" => Current,
            "CURRENT_DATE" => CurrentDate,
            "CURRENT_TIMESTAMP" => CurrentTimestamp,
            "DATABASE" => Database,
            "DEFAULT" => Default,
            "DEFERRABLE" => Deferrable,
            "DEFERRED" => Deferred,
            "DELETE" => Delete,
            "DESC" => Desc,
            "DISTINCT" => Distinct,
            "DO" => Do,
            "DROP" => Drop,
            "EACH" => Each,
            "ELSE" => Else,
            "END" => End,
            "ESCAPE" => Escape,
            "EXCEPT" => Except,
            "EXCLUDE" => Exclude,
            "EXISTS" => Exists,
            "EXPLAIN" => Explain,
            "FAIL" => Fail,
            "FILTER" => Filter,
            "FIRST" => First,
            "FOLLOWING" => Following,
            "FOR" => For,
            "FOREIGN" => Foreign,
            "FROM" => From,
            "FULL" => Full,
            "GENERATED" => Generated,
            "GLOB" => Glob,
            "GROUP" => Group,
            "GROUPS" => Groups,
            "HAVING" => Having,
            "IF" => If,
            "IGNORE" => Ignore,
            "IMMEDIATE" => Immediate,
            "IN" => In,
            "INDEX" => Index,
            "INDEXED" => Indexed,
            "INITIALLY" => Initially,
            "INNER" => Inner,
            "INSERT" => Insert,
            "INSTEAD" => Instead,
            "INTERSECT" => Intersect,
            "INTO" => Into,
            "IS" => Is,
            "JOIN" => Join,
            "KEY" => Key,
            "LAST" => Last,
            "LEFT" => Left,
            "LIKE" => Like,
            "LIMIT" => Limit,
            "MATCH" => Match,
            "NATURAL" => Natural,
            "NO" => No,
            "NOT" => Not,
            "NOTHING" => Nothing,
            "NULL" => Null,
            "NULLS" => Nulls,
            "OF" => Of,
            "OFFSET" => Offset,
            "ON" => On,
            "OR" => Or,
            "ORDER" => Order,
            "OTHERS" => Others,
            "OUTER" => Outer,
            "OVER" => Over,
            "PARTITION" => Partition,
            "PLAN" => Plan,
            "PRECEDING" => Preceding,
            "PRIMARY" => Primary,
            "QUERY" => Query,
            "RANGE" => Range,
            "REALIZED" => Realized,
            "RECURSIVE" => Recursive,
            "REFERENCES" => References,
            "REGEXP" => Regexp,
            "REINDEX" => Reindex,
            "RENAME" => Rename,
            "REPLACE" => Replace,
            "RESTRICT" => Restrict,
            "RETURNING" => Returning,
            "RIGHT" => Right,
            "ROLLBACK" => Rollback,
            "ROW" => Row,
            "ROWS" => Rows,
            "SELECT" => Select,
            "SEMI" => Semi,
            "SET" => Set,
            "TABLE" => Table,
            "TEMP" => Temp,
            "TEMPORARY" => Temporary,
            "THEN" => Then,
            "TIES" => Ties,
            "TO" => To,
            "TRANSACTION" => Transaction,
            "TRIGGER" => Trigger,
            "UNBOUNDED" => Unbounded,
            "UNION" => Union,
            "UNIQUE" => Unique,
            "UPDATE" => Update,
            "USING" => Using,
            "VACUUM" => Vacuum,
            "VALUES" => Values,
            "VIEW" => View,
            "VIRTUAL" => Virtual,
            "WHEN" => When,
            "WHERE" => Where,
            "WINDOW" => Window,
            "WITH" => With,
            "WITHOUT" => Without,
            _ => return None,
        })
    }

    /**
     * Whether this keyword may be used as a bare (unquoted) identifier.
     *
     * Structural and operator keywords remain reserved so clause boundaries are
     * unambiguous. Other words can be names where the grammar expects an identifier.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::Keyword;
     *
     * assert!(Keyword::Key.can_be_identifier()); // `CREATE TABLE t(key)` is fine
     * assert!(!Keyword::Select.can_be_identifier()); // must be quoted: `"select"`
     * ```
     */
    pub fn can_be_identifier(self) -> bool {
        !self.is_reserved()
    }

    /**
     * Reserved keywords: those that cannot serve as a bare identifier. Kept narrow
     * and centred on the tokens that would otherwise be swallowed inside the core
     * grammar (clause introducers, operators). Everything not listed here is treated
     * as usable-as-identifier.
     *
     * The join words (`LEFT`/`RIGHT`/`FULL`/`INNER`/`OUTER`/`CROSS`/`NATURAL`) and the
     * window words (`OVER`/`FILTER`/`WINDOW`) remain usable as ordinary names.
     * Their grammatical position distinguishes operators from names; bare aliases
     * refuse join words and a following named-window clause.
     *
     * `TABLE` is not here either: a user column may be named `table`
     * (`SELECT table FROM inventory`), and the word only ever follows a
     * statement keyword (`CREATE`, `DROP`, `CHANGE`, `OPTIMIZE`), which the parser reads
     * as a keyword token before any name.
     */
    pub fn is_reserved(self) -> bool {
        use Keyword::*;
        matches!(
            self,
            Add | All
                | And
                | As
                | Autoincrement
                | Between
                | Case
                | Change
                | Check
                | Collate
                | Commit
                | Constraint
                | Create
                | Deferrable
                | Delete
                | Distinct
                | Drop
                | Else
                | Escape
                | Except
                | Exists
                | Foreign
                | From
                | Group
                | Having
                | In
                | Index
                | Insert
                | Intersect
                | Into
                | Is
                | Join
                | Limit
                | Not
                | Null
                | On
                | Or
                | Primary
                | References
                | Returning
                | Select
                | Set
                | Then
                | To
                | Transaction
                | Union
                | Unique
                | Update
                | Using
                | Values
                | When
                | Where
                | With
        )
    }

    /**
     * Whether this word introduces a join. These words are legal identifiers and
     * explicit aliases but cannot be bare aliases at a join boundary.
     */
    pub fn is_join_keyword(self) -> bool {
        use Keyword::*;
        matches!(
            self,
            Natural | Left | Right | Full | Inner | Outer | Cross | Semi | Anti
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_is_case_insensitive() {
        assert_eq!(Keyword::lookup("select"), Some(Keyword::Select));
        assert_eq!(Keyword::lookup("SELECT"), Some(Keyword::Select));
        assert_eq!(Keyword::lookup("SeLeCt"), Some(Keyword::Select));
        assert_eq!(
            Keyword::lookup("current_timestamp"),
            Some(Keyword::CurrentTimestamp)
        );
        assert_eq!(Keyword::lookup("notakeyword"), None);
        assert_eq!(Keyword::lookup(""), None);
        // Too long to be any keyword.
        assert_eq!(Keyword::lookup("current_timestamp_x"), None);
    }

    #[test]
    fn as_str_round_trips_through_lookup() {
        // Every keyword's canonical spelling must look up back to itself.
        for kw in Keyword::ALL {
            assert_eq!(Keyword::lookup(kw.as_str()), Some(kw), "{}", kw.as_str());
        }
    }

    #[test]
    fn all_lists_each_keyword_once_in_alphabetical_order() {
        // Sorted spellings and the round trip pin ALL to the enum variants.
        for pair in Keyword::ALL.windows(2) {
            assert!(
                pair[0].as_str() < pair[1].as_str(),
                "{} >= {}",
                pair[0].as_str(),
                pair[1].as_str()
            );
        }
    }

    #[test]
    fn reserved_vs_identifier() {
        assert!(Keyword::Select.is_reserved());
        assert!(Keyword::From.is_reserved());
        assert!(!Keyword::Key.is_reserved());
        assert!(Keyword::Key.can_be_identifier());
        assert!(!Keyword::Where.can_be_identifier());
    }

    #[test]
    fn join_and_window_keywords_are_identifiers() {
        // Join and window words can be names outside their operator positions.
        for kw in [
            Keyword::Left,
            Keyword::Right,
            Keyword::Full,
            Keyword::Inner,
            Keyword::Outer,
            Keyword::Cross,
            Keyword::Natural,
            Keyword::Over,
            Keyword::Filter,
            Keyword::Window,
        ] {
            assert!(
                kw.can_be_identifier(),
                "{} must be usable as an identifier",
                kw.as_str()
            );
        }
        // The seven join words are JOIN_KW (never a bare alias); OVER/FILTER/WINDOW are not.
        for kw in [
            Keyword::Left,
            Keyword::Right,
            Keyword::Full,
            Keyword::Inner,
            Keyword::Outer,
            Keyword::Cross,
            Keyword::Natural,
        ] {
            assert!(kw.is_join_keyword(), "{} is a join keyword", kw.as_str());
        }
        assert!(!Keyword::Over.is_join_keyword());
        assert!(!Keyword::Window.is_join_keyword());
        assert!(
            !Keyword::Join.is_join_keyword(),
            "JOIN itself stays reserved"
        );
        assert!(Keyword::Join.is_reserved());
    }

    #[test]
    fn fallback_keywords_are_identifiers() {
        // Nonstructural words remain usable as names.
        assert!(Keyword::Each.can_be_identifier());
        assert!(Keyword::Generated.can_be_identifier());
        assert!(Keyword::Always.can_be_identifier());
    }
}
