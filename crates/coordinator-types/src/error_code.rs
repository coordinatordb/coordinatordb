/*!
 * The error-code registry.
 *
 * Every error the engine, the server, or the client reports carries one
 * [`ErrorCode`]: a number and a symbolic name that say *what kind* of error it is.
 * The message next to it holds the details of the one case (a table name, a byte
 * offset); clients and logs identify an error by its number, never by its text.
 *
 * The registry is the single list in the `error_codes!` invocation below. Its
 * contract:
 *
 * - An active code's number and name stay stable: never renumbered or renamed.
 * - A new kind of error gets a new entry at the end of its thousands range.
 * - `0` is not a code: it stands for success where a numeric slot needs a value.
 * - The thousands digit is the [`ErrorCategory`].
 *
 * The numbers are this project's own.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ErrorCategory, ErrorCode};
 *
 * let code = ErrorCode::UnknownTable;
 * assert_eq!((code.number(), code.name()), (1002, "UNKNOWN_TABLE"));
 * assert_eq!(code.category(), ErrorCategory::Sql);
 * assert_eq!(ErrorCode::from_number(1002), Some(code));
 * assert_eq!(ErrorCode::from_number(0), None);
 * ```
 */

use std::fmt;

/**
 * The broad class of an error, fixed by the thousands digit of its code. Callers
 * branch on the category when every code of a class is handled alike.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ErrorCategory, ErrorCode};
 *
 * assert_eq!(ErrorCode::CheckViolation.category(), ErrorCategory::Constraint);
 * assert_eq!(ErrorCode::DatabaseInUse.category(), ErrorCategory::Io);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorCategory {
    /** 1000–1999: the query or its SQL text cannot run as written. */
    Sql,
    /** 2000–2999: catalog metadata or table data is corrupt. */
    Format,
    /** 3000–3999: storage or network input/output failed. */
    Io,
    /** 4000–4999: a write violated a constraint. */
    Constraint,
    /** 5000–5999: the server, the wire protocol, or the engine itself failed. */
    Server,
    /** 6000–6999: a statement went past a limit set on what it may use. */
    ResourceLimit,
}

/**
 * Generate [`ErrorCode`] and its lookup tables from one list, so a code's number and
 * name sit on the same line and cannot drift apart.
 *
 * Each entry is `/** description */ Variant = number, "NAME";`. The macro emits the
 * enum with explicit discriminants, [`ErrorCode::ALL`] in list order,
 * [`ErrorCode::name`], and [`ErrorCode::from_number`]. The list must be in ascending
 * number order; a compile-time check below enforces it.
 */
macro_rules! error_codes {
    ($( $(#[$meta:meta])* $variant:ident = $number:literal, $name:literal; )+) => {
        /**
         * An active error code: a stable number and symbolic name that identify the kind
         * of an error. See the module documentation for the registry contract.
         *
         * The enum is `#[non_exhaustive]`: new codes are appended over time, so a
         * `match` outside this crate needs a wildcard arm.
         *
         * # Examples
         *
         * ```
         * use coordinator_types::ErrorCode;
         *
         * let code = ErrorCode::from_number(4004).unwrap();
         * assert_eq!(code, ErrorCode::CheckViolation);
         * assert_eq!(code.to_string(), "CHECK_VIOLATION");
         * ```
         */
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        #[repr(u16)]
        #[non_exhaustive]
        pub enum ErrorCode {
            $( $(#[$meta])* $variant = $number, )+
        }

        impl ErrorCode {
            /** Every code, in registry order (ascending numbers). */
            pub const ALL: &'static [ErrorCode] = &[$(ErrorCode::$variant),+];

            /**
             * The symbolic name, e.g. `"UNKNOWN_TABLE"`: upper case with underscores,
             * as printed in parentheses at the end of an error's text.
             */
            pub const fn name(self) -> &'static str {
                match self {
                    $(ErrorCode::$variant => $name,)+
                }
            }

            /**
             * The code with the number `number`.
             *
             * # Returns
             *
             * `None` for `0` (success) and for any number the registry does not list.
             *
             * # Examples
             *
             * ```
             * use coordinator_types::ErrorCode;
             *
             * assert_eq!(ErrorCode::from_number(1001), Some(ErrorCode::SyntaxError));
             * assert_eq!(ErrorCode::from_number(1016), None);
             * assert_eq!(ErrorCode::from_number(u16::MAX), None);
             * ```
             */
            pub const fn from_number(number: u16) -> Option<ErrorCode> {
                match number {
                    $($number => Some(ErrorCode::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

error_codes! {
    // 1000–1999: the query and its SQL.

    /** A statement failed for a reason no more specific code describes. Fallback only. */
    SqlError = 1000, "SQL_ERROR";
    /** The SQL text does not follow the grammar. */
    SyntaxError = 1001, "SYNTAX_ERROR";
    /** A statement names a table (or a table-like source) that does not exist. */
    UnknownTable = 1002, "UNKNOWN_TABLE";
    /** A statement names a column that no source in scope has. */
    UnknownColumn = 1003, "UNKNOWN_COLUMN";
    /** A database qualifier names a database that does not exist. */
    UnknownDatabase = 1004, "UNKNOWN_DATABASE";
    /** A statement names an index that does not exist. */
    UnknownIndex = 1005, "UNKNOWN_INDEX";
    /** A statement names a view that does not exist. */
    UnknownView = 1006, "UNKNOWN_VIEW";
    /**
     * A statement calls a function (scalar, aggregate, window, or table-valued) that does not
     * exist.
     */
    UnknownFunction = 1008, "UNKNOWN_FUNCTION";
    /** A CREATE or RENAME target name is already in use. */
    ObjectAlreadyExists = 1010, "OBJECT_ALREADY_EXISTS";
    /** A column name matches columns of more than one source in scope. */
    AmbiguousColumn = 1011, "AMBIGUOUS_COLUMN";
    /** A value given to a function, clause, or command is not acceptable there. */
    InvalidArgument = 1012, "INVALID_ARGUMENT";
    /** The statement uses a feature the engine does not implement. */
    UnsupportedFeature = 1013, "UNSUPPORTED_FEATURE";
    /**
     * The operation does not fit the state of the transaction: e.g. `COMMIT` or `ROLLBACK`
     * with no active transaction, nested `BEGIN`, a query in an aborted transaction, or a
     * statement that cannot run inside a transaction.
     */
    InvalidTransactionState = 1014, "INVALID_TRANSACTION_STATE";
    /** A statement modifies a protected system object or explicitly writes a REALIZED column. */
    ReadOnly = 1017, "READ_ONLY";
    /** A value has the wrong type for where it is used. */
    TypeMismatch = 1018, "TYPE_MISMATCH";
    /** A string or blob result is larger than the engine allows. */
    StringTooLong = 1021, "STRING_TOO_LONG";
    /**
     * Input data is malformed: text that is not valid JSON, or text that is no value of
     * any member of the `Variant` it is read as.
     */
    IncorrectData = 1025, "INCORRECT_DATA";
    /**
     * The SQL text ends before the statement does: an open quote or literal, or a statement cut
     * short.
     */
    IncompleteInput = 1026, "INCOMPLETE_INPUT";
    /** Two column lists that must be the same width are not. */
    ColumnCountMismatch = 1027, "COLUMN_COUNT_MISMATCH";
    /** A function is called with a number of arguments it does not accept. */
    WrongArgumentCount = 1028, "WRONG_ARGUMENT_COUNT";
    /** A function or a function modifier is used where it is not allowed. */
    FunctionMisuse = 1029, "FUNCTION_MISUSE";
    /** `OVER name` or a window definition refers to a window that is not defined. */
    UnknownWindow = 1030, "UNKNOWN_WINDOW";
    /** A definition refers to itself: a view, a generated column, or a window chain. */
    CircularReference = 1031, "CIRCULAR_REFERENCE";
    /** A statement exceeds an engine or configured input-spool limit. */
    SqlLimitExceeded = 1032, "SQL_LIMIT_EXCEEDED";
    /** A table, index, view, CTE, or window definition breaks a rule of its statement. */
    InvalidDefinition = 1033, "INVALID_DEFINITION";
    /** A DROP or ALTER is refused because other objects depend on the target. */
    DependentObjectsExist = 1035, "DEPENDENT_OBJECTS_EXIST";
    /** The same column name is given twice where names must be unique. */
    DuplicateColumn = 1036, "DUPLICATE_COLUMN";
    /** A type name names no data type family, or spells a case-sensitive family in the wrong case. */
    UnknownType = 1037, "UNKNOWN_TYPE";
    /**
     * A data type has invalid parameters or an invalid nesting: `Decimal(77, 2)`,
     * `FixedString(0)`, `Nullable(Array(T))`, a Nullable `Map` key, a Variant inside a Variant,
     * a `NULL` or `NOT NULL` modifier on a column of a Nullable type.
     */
    InvalidTypeDefinition = 1038, "INVALID_TYPE_DEFINITION";
    /** A data type that has no stored values (`Nothing`) is used as the type of a column. */
    DataTypeCannotBeUsedInTables = 1039, "DATA_TYPE_CANNOT_BE_USED_IN_TABLES";
    /** A function, operator, aggregate, clause, or index does not accept an argument of this type. */
    IllegalTypeOfArgument = 1040, "ILLEGAL_TYPE_OF_ARGUMENT";
    /** Values of several types must share one type, and no common type exists. */
    NoCommonType = 1041, "NO_COMMON_TYPE";
    /**
     * A value cannot be converted to the target type: no conversion exists, the value is out of
     * range for an exact conversion, or NULL is converted to a non-Nullable type.
     */
    CannotConvertType = 1042, "CANNOT_CONVERT_TYPE";
    /**
     * Text is not a valid value of the type it is parsed as, and no code of the type's
     * family says more: an integer, a `Decimal`, or an interval that does not begin with a
     * digit or a sign, a value followed by more text (`'1.5x'` as a `Float64`,
     * `'2024-01-01x'` as a `Date`, `'1704450030.5'` as a `DateTime`), or any text
     * `checked_cast` does not read as an integer of at most 64 bits.
     */
    CannotParseText = 1043, "CANNOT_PARSE_TEXT";
    /** A string or number is not an element of the Enum it is converted to. */
    UnknownElementOfEnum = 1044, "UNKNOWN_ELEMENT_OF_ENUM";
    /** A Decimal computation or conversion exceeds the range of its type. */
    DecimalOverflow = 1045, "DECIMAL_OVERFLOW";
    /** A value is longer than the `FixedString(N)` it is converted to. */
    TooLargeStringSize = 1046, "TOO_LARGE_STRING_SIZE";
    /** An integer division or remainder has a zero divisor. */
    IllegalDivision = 1047, "ILLEGAL_DIVISION";
    /** A type or a function names a time zone that does not exist. */
    UnknownTimezone = 1048, "UNKNOWN_TIMEZONE";
    /**
     * Arrays that must have one length do not: the arrays of a `Nested` structure's
     * columns in a row written, the arrays `nested` zips, or an array converted to a
     * `QBit` of another dimension.
     */
    SizesOfArraysDontMatch = 1049, "SIZES_OF_ARRAYS_DONT_MATCH";
    /**
     * `LowCardinality` wraps a type it does not pay off for: a fixed-size type no wider than
     * eight bytes other than a date or time.
     */
    SuspiciousTypeForLowCardinality = 1050, "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY";
    /**
     * A scalar subquery returns no row, and its type cannot be `Nullable` (an array or a map),
     * so no value stands for the missing row.
     */
    IncorrectResultOfScalarSubquery = 1051, "INCORRECT_RESULT_OF_SCALAR_SUBQUERY";
    /**
     * Text does not begin with the number it is parsed as: a float with no digit (`'x'`), an
     * integer whose sign no digit follows (`'+'`) or that is negative for an unsigned type,
     * or a `Decimal` whose exponent is malformed or out of range.
     */
    CannotParseNumber = 1052, "CANNOT_PARSE_NUMBER";
    /** Text parsed as a `Bool` is not `true`, `false`, or another word the conversion takes. */
    CannotParseBool = 1053, "CANNOT_PARSE_BOOL";
    /** Text parsed as a `Date` or a `Date32` does not begin with a date. */
    CannotParseDate = 1054, "CANNOT_PARSE_DATE";
    /**
     * Text parsed as a `DateTime`, a `DateTime64`, a `Time`, or a `Time64` does not begin
     * with a date and time or a time, or its date is no calendar day.
     */
    CannotParseDatetime = 1055, "CANNOT_PARSE_DATETIME";
    /** Text parsed as a `UUID` does not begin with one. */
    CannotParseUuid = 1056, "CANNOT_PARSE_UUID";
    /** Text parsed as an `IPv4` is not an IPv4 address. */
    CannotParseIpv4 = 1057, "CANNOT_PARSE_IPV4";
    /** Text parsed as an `IPv6` is not an IPv6 address. */
    CannotParseIpv6 = 1058, "CANNOT_PARSE_IPV6";
    /** The text of an array does not begin with `[`, or a character other than a comma follows an element. */
    CannotReadArrayFromText = 1059, "CANNOT_READ_ARRAY_FROM_TEXT";
    /** In the text of a map, a character other than a comma follows an entry. */
    CannotReadMapFromText = 1060, "CANNOT_READ_MAP_FROM_TEXT";
    /**
     * The text of a composite value lacks a character its syntax needs at that place (the
     * `(` or the commas of a tuple, the `{` or a `:` of a map, the quotes around a date),
     * or ends before the value does.
     */
    CannotParseInputAssertionFailed = 1061, "CANNOT_PARSE_INPUT_ASSERTION_FAILED";
    /**
     * A string in the text of a composite value is not a single-quoted string: the opening
     * quote is missing, the closing one never comes, or an escape is malformed.
     */
    CannotParseQuotedString = 1062, "CANNOT_PARSE_QUOTED_STRING";
    /** More text follows the text of a whole array, tuple, or map. */
    UnexpectedDataAfterParsedValue = 1063, "UNEXPECTED_DATA_AFTER_PARSED_VALUE";
    /**
     * A position names no element of a tuple or of a `QBit` (`tuple_element((1, 2), 3)`), or
     * the offset or the length of a `substring`-like function leaves the `Int64` range.
     */
    ArgumentOutOfBound = 1064, "ARGUMENT_OUT_OF_BOUND";
    /**
     * An integer, a `Decimal`, or an interval is parsed from empty text, a string
     * compared with an integer is empty (or a lone `-` for a signed integer), or
     * streaming binary_rows input ends inside a value.
     */
    AttemptToReadAfterEof = 1065, "ATTEMPT_TO_READ_AFTER_EOF";
    /**
     * The locale of an `ORDER BY ... COLLATE 'locale'` is not one of the collation locales,
     * or one of its keywords has a value the keyword does not take
     * (`COLLATE 'en-u-ks-foo'`).
     */
    UnsupportedCollationLocale = 1066, "UNSUPPORTED_COLLATION_LOCALE";
    /**
     * An `ORDER BY ... COLLATE 'locale'` key is not a `String`, nor a `Nullable`,
     * `LowCardinality`, `Array`, or `Tuple` holding one, or an element of a tuple a
     * query's `ORDER BY` builds is not one (`ORDER BY (name, id) COLLATE 'de'`).
     */
    BadCollation = 1067, "BAD_COLLATION";
    /**
     * A bare `UNION` joins two selects:, it must say `UNION ALL` or
     * `UNION DISTINCT`.
     */
    ExpectedAllOrDistinct = 1068, "EXPECTED_ALL_OR_DISTINCT";
    /** A recursive CTE needs more than 1000 rounds of its recursive selects. */
    TooDeepRecursion = 1069, "TOO_DEEP_RECURSION";
    /**
     * A `LIMIT` or `OFFSET` is not a constant of a native integer, `Bool`, or float type
     * (`LIMIT x`, `LIMIT NULL`, `LIMIT '2'`), or its value is neither an integer that
     * `UInt64` or `Int64` holds nor a fraction between 0 and 1 (`LIMIT 1.5`).
     */
    InvalidLimitExpression = 1070, "INVALID_LIMIT_EXPRESSION";
    /**
     * `CREATE TABLE ... ENGINE = name` names no registered table engine, or a database
     * being opened has a table of an engine that is not registered.
     */
    UnknownStorage = 1071, "UNKNOWN_STORAGE";
    /** `CREATE INDEX ... TYPE name(...)` names no registered index type. */
    UnknownIndexType = 1072, "UNKNOWN_INDEX_TYPE";
    /** A `SETTINGS` clause names a setting the table's engine does not have. */
    UnknownSetting = 1073, "UNKNOWN_SETTING";
    /** A value in a `SETTINGS` clause is not one its setting takes. */
    InvalidSettingValue = 1074, "INVALID_SETTING_VALUE";
    /** The arguments of `ENGINE = name(...)` are not the ones the engine takes. */
    InvalidEngineArguments = 1075, "INVALID_ENGINE_ARGUMENTS";
    /** `CREATE INDEX ... TYPE` asks for a text index on a table whose engine keeps none. */
    TextIndexNotSupportedByEngine = 1078, "TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE";
    /** DELETE FROM targets a table whose engine does not support lightweight deletion. */
    UpdateDeleteNotSupportedByEngine = 1079, "UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE";
    /**
     * An `ORDER BY` or `PRIMARY KEY` storage clause for an engine that keeps no sorting
     * key.
     */
    SortingKeyNotSupportedByEngine = 1085, "SORTING_KEY_NOT_SUPPORTED_BY_ENGINE";
    /** A column of a type the table's engine cannot store. */
    ColumnTypeNotSupportedByEngine = 1086, "COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE";
    /**
     * An element of a storage clause's `ORDER BY` or `PRIMARY KEY` is not a stored column
     * of the table: an expression, a constant, or an `ALIAS` column.
     */
    SortingKeyElementNotAStoredColumn = 1088, "SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN";
    /** A column appears twice in a storage clause's `ORDER BY` or `PRIMARY KEY`. */
    DuplicateSortingKeyColumn = 1089, "DUPLICATE_SORTING_KEY_COLUMN";
    /** A storage clause's `PRIMARY KEY` is not a prefix of its `ORDER BY`. */
    PrimaryKeyNotPrefixOfSortingKey = 1090, "PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY";
    /**
     * An `INSERT` into a table that already has as many parts as its
     * `part_limit` setting allows; merging the parts (`OPTIMIZE TABLE`) lowers
     * the count.
     */
    TooManyParts = 1091, "TOO_MANY_PARTS";
    /**
     * `ALTER TABLE ... MODIFY SETTING` on a table whose engine cannot change its settings
     * once the table exists.
     */
    AlterSettingsNotSupportedByEngine = 1092, "ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE";
    /**
     * `ALTER TABLE ... MODIFY SETTING` changes a setting the table's engine fixes when the
     * table is created (`index_step` of `ColumnStore`).
     */
    ReadonlySetting = 1093, "READONLY_SETTING";
    /**
     * A setting constraint was violated: either storage-clause settings contradict each other
     * (e.g. `min_rows` above `max_rows`), or a session/request setting or `SETTINGS PROFILE`
     * definition violates `READONLY`, `MIN`, or `MAX` bounds.
     */
    SettingConstraintViolation = 1094, "SETTING_CONSTRAINT_VIOLATION";
    /**
     * `OPTIMIZE TABLE` of a table whose background maintenance `SYSTEM STOP MERGES`
     * stopped, as the engine refuses the merge until `SYSTEM START MERGES`.
     */
    MergesStopped = 1095, "MERGES_STOPPED";
    /**
     * `ALTER TABLE` changes a column the table's sorting key needs: a `DROP COLUMN` or a
     * `RENAME COLUMN` of a key column, or a `MODIFY COLUMN` to a type that would change how
     * the key is stored.
     */
    AlterOfColumnIsForbidden = 1096, "ALTER_OF_COLUMN_IS_FORBIDDEN";
    /**
     * `ALTER TABLE ... UPDATE` assigns a key column, a `REALIZED` column, or a
     * column that a materialized key depends on.
     */
    CannotUpdateColumn = 1097, "CANNOT_UPDATE_COLUMN";
    /**
     * A statement waiting for a mutation gave up because the mutation failed or was killed; the
     * mutation that failed stays in `system.table_changes`, retrying.
     */
    Unfinished = 1098, "UNFINISHED";
    /** `ALTER TABLE ... UPDATE` assigns one column twice. */
    MultipleAssignmentsToColumn = 1099, "MULTIPLE_ASSIGNMENTS_TO_COLUMN";
    /**
     * `ALTER TABLE ... DROP/RENAME/MODIFY COLUMN` names a column the table lacks, or a
     * mutation of a `MemoryStore` table assigns a column a block does not hold.
     */
    NotFoundColumnInBlock = 1100, "NOT_FOUND_COLUMN_IN_BLOCK";
    /** An aggregate query references a column outside its grouping keys or aggregates. */
    NotAnAggregate = 1101, "NOT_AN_AGGREGATE";
    /** The condition passed to `throw_if` evaluated to a nonzero value. */
    FunctionThrowIfValueIsNonZero = 1102, "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO";
    /** An array or an aggregate's array state exceeds its native size limit. */
    TooLargeArraySize = 1103, "TOO_LARGE_ARRAY_SIZE";
    /** A schema-less table source has no rows or matching objects from which to infer columns. */
    CannotExtractTableStructure = 1104, "CANNOT_EXTRACT_TABLE_STRUCTURE";
    /** A table function names a cluster that is not configured. */
    ClusterDoesntExist = 1105, "CLUSTER_DOESNT_EXIST";
    /** The authenticated user has no SELECT right on a named object. */
    AccessDenied = 1106, "ACCESS_DENIED";
    /** A table function names a dictionary that does not exist. */
    UnknownDictionary = 1107, "UNKNOWN_DICTIONARY";
    /** A table's definition changed while an INSERT was writing it. */
    ConcurrentDdl = 1108, "CONCURRENT_DDL";
    /** A table change names a projection that does not exist. */
    UnknownProjection = 1109, "UNKNOWN_PROJECTION";
    /** A transaction conflicted with a concurrent committed write or catalog change. */
    TransactionConflict = 1110, "TRANSACTION_CONFLICT";
    /** `ROLLBACK TO` or `RELEASE` named a savepoint that does not exist in the current transaction. */
    UnknownSavepoint = 1111, "UNKNOWN_SAVEPOINT";
    /** A query references a positional or named bind parameter that was not supplied. */
    UnknownQueryParameter = 1112, "UNKNOWN_QUERY_PARAMETER";
    /** `EXECUTE` received a different number of arguments than the prepared statement requires. */
    InvalidParameterCount = 1113, "INVALID_PARAMETER_COUNT";
    /** `PREPARE` named a prepared statement that already exists in this session. */
    PreparedStatementAlreadyExists = 1114, "PREPARED_STATEMENT_ALREADY_EXISTS";
    /** `EXECUTE` or `DEALLOCATE` named a prepared statement that does not exist in this session. */
    UnknownPreparedStatement = 1115, "UNKNOWN_PREPARED_STATEMENT";
    /** `INSERT` supplied a non-`DEFAULT` value for a `GENERATED ALWAYS AS IDENTITY` column without `OVERRIDING SYSTEM VALUE`. */
    GeneratedAlwaysColumn = 1116, "GENERATED_ALWAYS_COLUMN";
    /** `nextval` reached the maximum or minimum bound of a `NO CYCLE` sequence. */
    SequenceExhausted = 1117, "SEQUENCE_EXHAUSTED";
    /** `GROUPING SETS`, `ROLLUP`, `CUBE`, or `WITH TOTALS` expanded past the engine's grouping-set limit. */
    TooManyGroupingSets = 1118, "TOO_MANY_GROUPING_SETS";
    /** `ON CONFLICT` or `REPLACE INTO` lacks a usable conflict target (`UNIQUE` constraint, explicit columns, or `PRIMARY KEY`). */
    ConflictTargetRequired = 1119, "CONFLICT_TARGET_REQUIRED";
    /** A materialized view references itself directly or transitively, or its incremental trigger chain exceeded the nesting limit. */
    MaterializedViewCycle = 1120, "MATERIALIZED_VIEW_CYCLE";
    /** A trigger execution chain exceeded the maximum nesting depth (`MAX_TRIGGER_DEPTH = 16`). */
    TriggerRecursionLimit = 1121, "TRIGGER_RECURSION_LIMIT";
    /** A stored procedure call chain exceeded the maximum nesting depth (`MAX_CALL_DEPTH = 32`). */
    ProcedureRecursionLimit = 1122, "PROCEDURE_RECURSION_LIMIT";
    /** A stored procedure or `DO` block raised an explicit user exception via `RAISE EXCEPTION`. */
    ProcedureException = 1123, "PROCEDURE_EXCEPTION";
    /** `SELECT ... INTO STRICT` inside a stored procedure or `DO` block returned zero rows. */
    NoDataFound = 1124, "NO_DATA_FOUND";
    /** `SELECT ... INTO STRICT` inside a stored procedure or `DO` block returned more than one row. */
    TooManyRows = 1125, "TOO_MANY_ROWS";
    /** One `INSERT` statement touched more distinct partitions than `max_partitions_per_insert_block` allows. */
    TooManyPartitions = 1126, "TOO_MANY_PARTITIONS";
    /** `PARTITION BY` or partition management DDL was used on a table engine without `Capability::Partitioning`. */
    PartitioningNotSupportedByEngine = 1127, "PARTITIONING_NOT_SUPPORTED_BY_ENGINE";
    /** `ATTACH` or `MOVE` referenced a partition or detached part that does not exist. */
    UnknownPartition = 1128, "UNKNOWN_PARTITION";
    /** A cluster management command referenced a node ID that does not exist in the metastore. */
    UnknownNode = 1129, "UNKNOWN_NODE";
    /** `SYSTEM ADD NODE` tried to register a node ID that already exists in the metastore. */
    NodeAlreadyExists = 1130, "NODE_ALREADY_EXISTS";
    /** A backup manifest or lock already exists at the target destination, or the backup job ID is already in use. */
    BackupAlreadyExists = 1131, "BACKUP_ALREADY_EXISTS";
    /** A backup manifest, base backup, requested table/database/partition inside a backup, or backup job ID was not found. */
    BackupNotFound = 1132, "BACKUP_NOT_FOUND";
    /** `RESTORE` with `mode = 'create'` encountered an existing non-empty table while `allow_non_empty_tables = 0`. */
    BackupTableNotEmpty = 1133, "BACKUP_TABLE_NOT_EMPTY";
    /** A backup path, disk name, or remote prefix violates configured backup allow-lists or overlaps a live object-storage namespace. */
    BackupDestinationNotAllowed = 1134, "BACKUP_DESTINATION_NOT_ALLOWED";
    /** An existing table's schema, engine, or partitioning is incompatible with the backup, or cluster shard topology does not match under `strict_topology = 1`. */
    BackupSchemaMismatch = 1135, "BACKUP_SCHEMA_MISMATCH";
    /** `CREATE USER` (without `IF NOT EXISTS`) or `ALTER USER ... RENAME TO` targeted an existing user name. */
    UserAlreadyExists = 1136, "USER_ALREADY_EXISTS";
    /** An RBAC statement referenced a user or grantee that does not exist. */
    UnknownUser = 1137, "UNKNOWN_USER";
    /** `CREATE ROLE` (without `IF NOT EXISTS`) or `ALTER ROLE ... RENAME TO` targeted an existing role name. */
    RoleAlreadyExists = 1138, "ROLE_ALREADY_EXISTS";
    /** An RBAC statement or `SET ROLE` referenced a role that does not exist. */
    UnknownRole = 1139, "UNKNOWN_ROLE";
    /** `GRANT <role> TO <role>` would introduce a self-reference or cycle in the role inheritance graph. */
    RoleCycle = 1140, "ROLE_CYCLE";
    /** An RBAC operation violated a semantic or safety invariant (empty password, invalid Argon2id hash, invalid `VALID UNTIL`, user/role name collision, reserved name, invalid privilege/target pair, self-drop/rename, or anti-lockout violation). */
    InvalidAccessOperation = 1142, "INVALID_ACCESS_OPERATION";
    /** `CREATE ROW POLICY` (without `IF NOT EXISTS`) or `ALTER ROW POLICY ... RENAME TO` targeted an existing policy on the same table. */
    RowPolicyAlreadyExists = 1143, "ROW_POLICY_ALREADY_EXISTS";
    /** `ALTER ROW POLICY`, `DROP ROW POLICY` (without `IF EXISTS`), or `SHOW CREATE ROW POLICY` named a policy that does not exist. */
    UnknownRowPolicy = 1144, "UNKNOWN_ROW_POLICY";
    /** `CREATE SETTINGS PROFILE` (without `IF NOT EXISTS`) or `ALTER SETTINGS PROFILE ... RENAME TO` targeted an existing profile name. */
    SettingsProfileAlreadyExists = 1145, "SETTINGS_PROFILE_ALREADY_EXISTS";
    /** `ALTER`, `DROP`, `SHOW CREATE`, or `INHERIT` referenced a settings profile that does not exist. */
    UnknownSettingsProfile = 1146, "UNKNOWN_SETTINGS_PROFILE";
    /** `INHERIT` in `CREATE` or `ALTER SETTINGS PROFILE` would introduce a self-reference or inheritance cycle. */
    SettingsProfileCycle = 1147, "SETTINGS_PROFILE_CYCLE";
    /** `CREATE QUOTA` (without `IF NOT EXISTS`) or `ALTER QUOTA ... RENAME TO` targeted an existing quota name. */
    QuotaAlreadyExists = 1148, "QUOTA_ALREADY_EXISTS";
    /** `ALTER QUOTA`, `DROP QUOTA` (without `IF EXISTS`), or `SHOW CREATE QUOTA` named a quota that does not exist. */
    UnknownQuota = 1149, "UNKNOWN_QUOTA";

    // 2000–2999: the database file or a table's data file is corrupt.

    /** Catalog metadata or stored table data is not a valid structure. */
    FormatError = 2000, "FORMAT_ERROR";
    /** A block of a table's data file does not match its checksum. */
    ChecksumDoesntMatch = 2001, "CHECKSUM_DOESNT_MATCH";
    /**
     * A compressed block of a table's data file does not decompress to its recorded size,
     * an external input stream is corrupt, truncated, or has trailing garbage, or its
     * compression method is unknown.
     */
    CannotDecompress = 2002, "CANNOT_DECOMPRESS";
    /**
     * A table has more broken parts than its `max_broken_parts` and
     * `max_broken_parts_bytes` settings take for a crash's: its load moves none of
     * them and fails, as the engine refuses the table.
     */
    TooManyUnexpectedDataParts = 2003, "TOO_MANY_UNEXPECTED_DATA_PARTS";
    /** A backup manifest has an unsupported format or version, malformed JSON, a missing referenced file, or a size/CRC32C checksum mismatch. */
    BackupCorrupted = 2004, "BACKUP_CORRUPTED";
    /** A persistent database or table file was written by an incompatible newer or retired CoordinatorDB format version. */
    IncompatibleFormatVersion = 2005, "INCOMPATIBLE_FORMAT_VERSION";

    // 3000–3999: input/output.

    /** Reading or writing storage, or talking to a peer, failed. */
    IoError = 3000, "IO_ERROR";
    /** Another process has the database open: it holds the database's `LOCK` file. */
    DatabaseInUse = 3002, "DATABASE_IN_USE";
    /** A remote object storage operation (S3, Cloudflare R2, or compatible) failed. */
    ObjectStorageError = 3003, "OBJECT_STORAGE_ERROR";
    /** A write or mutation targeted an object storage disk configured as read-only. */
    ObjectStorageReadOnly = 3004, "OBJECT_STORAGE_READ_ONLY";
    /** A query referenced a named external storage connection that is not configured. */
    UnknownStorageConnection = 3005, "UNKNOWN_STORAGE_CONNECTION";

    // 4000–4999: constraint violations.

    /** A constraint failed and its kind is not known. Fallback only. */
    ConstraintViolation = 4000, "CONSTRAINT_VIOLATION";
    /** A write made a CHECK expression false. */
    CheckViolation = 4004, "CHECK_VIOLATION";
    /** A write repeats a value declared UNIQUE. */
    UniqueViolation = 4005, "UNIQUE_VIOLATION";
    /** A write leaves a referencing row without its declared parent key. */
    ForeignKeyViolation = 4006, "FOREIGN_KEY_VIOLATION";
    /** A written row (`INSERT`, `UPDATE`, or `MERGE`) violated an active `ROW POLICY` check predicate. */
    RowPolicyViolation = 4007, "ROW_POLICY_VIOLATION";

    // 5000–5999: server, protocol, and engine faults.

    /** A failure from outside the engine whose kind is not known. Fallback only. */
    UnknownError = 5000, "UNKNOWN_ERROR";
    /** A peer sent a message that breaks the wire protocol. */
    ProtocolError = 5001, "PROTOCOL_ERROR";
    /** The command line or the configuration is invalid. */
    ConfigurationError = 5002, "CONFIGURATION_ERROR";
    /** A response does not fit in the protocol's frame limit. */
    ResponseTooLarge = 5003, "RESPONSE_TOO_LARGE";
    /** The engine broke one of its own invariants. A bug, never a user error. */
    InternalError = 5004, "INTERNAL_ERROR";
    /** A request does not fit in the protocol's frame limit. */
    RequestTooLarge = 5006, "REQUEST_TOO_LARGE";
    /** HTTP or native access requires credentials, but none were supplied. */
    AuthenticationRequired = 5007, "AUTHENTICATION_REQUIRED";
    /** HTTP Basic or native credentials are malformed, unknown, or do not match. */
    AuthenticationFailed = 5008, "AUTHENTICATION_FAILED";
    /** The distributed Raft metastore lost quorum or could not elect a leader before the deadline. */
    NoMetastoreQuorum = 5009, "NO_METASTORE_QUORUM";
    /** A metastore write reached a node that is not the current Raft leader. */
    NotMetastoreLeader = 5010, "NOT_METASTORE_LEADER";
    /** A shard failover could not proceed because another failover is active or no replica is eligible. */
    ShardFailoverInProgress = 5011, "SHARD_FAILOVER_IN_PROGRESS";
    /** A distributed 2PC commit decision could not be confirmed due to metastore quorum loss or timeout. */
    DistributedTxOutcomeUnknown = 5012, "DISTRIBUTED_TX_OUTCOME_UNKNOWN";
    /** The authenticated user account is disabled (`DISABLE`) or expired (`VALID UNTIL`). */
    AccountDisabled = 5013, "ACCOUNT_DISABLED";
    /** A server-side pinned search snapshot lease expired or was evicted before Phase-2 locator fetch. */
    SearchSnapshotExpired = 5014, "SEARCH_SNAPSHOT_EXPIRED";
    /** A native client or cluster peer advertised a wire protocol version outside the supported range. */
    IncompatibleProtocolVersion = 5015, "INCOMPATIBLE_PROTOCOL_VERSION";
    /** Cluster upgrade finalization or a version-gated operation cannot proceed until all cluster nodes upgrade. */
    ClusterUpgradeBlocked = 5016, "CLUSTER_UPGRADE_BLOCKED";

    // 6000–6999: resource limits.

    /**
     * A statement's buffered rows and states would need more memory than its
     * `max_query_memory` setting allows, as the engine's `MEMORY_LIMIT_EXCEEDED` for a
     * query.
     */
    QueryMemoryLimitExceeded = 6001, "QUERY_MEMORY_LIMIT_EXCEEDED";
    /** The process-wide tracked memory budget would be exceeded. */
    ServerMemoryLimitExceeded = 6002, "SERVER_MEMORY_LIMIT_EXCEEDED";
    /** The server already executes its configured maximum number of queries. */
    TooManyQueries = 6003, "TOO_MANY_QUERIES";
    /** The server already has its configured maximum number of client connections. */
    TooManyConnections = 6004, "TOO_MANY_CONNECTIONS";
    /** A statement exceeded its `max_query_time` deadline. */
    TimeoutExceeded = 6005, "TIMEOUT_EXCEEDED";
    /** A repeated table source kept producing empty passes instead of rows. */
    TooManyRetriesToFetchParts = 6006, "TOO_MANY_RETRIES_TO_FETCH_PARTS";
    /** Cancellation of the running statement was requested through its query status. */
    QueryWasCancelled = 6007, "QUERY_WAS_CANCELLED";
    /** The async insert queue memory budget cannot admit a non-waiting insert. */
    AsyncInsertQueueFull = 6008, "ASYNC_INSERT_QUEUE_FULL";
    /** Waiting for an async insert batch to flush exceeded `wait_for_async_insert_timeout`. */
    AsyncInsertTimeout = 6009, "ASYNC_INSERT_TIMEOUT";
    /** An active `BACKUP` or `RESTORE` job was cancelled via `KILL BACKUP`, query cancellation, or cluster abort. */
    BackupWasCancelled = 6010, "BACKUP_WAS_CANCELLED";
    /** The number of concurrent backup/restore jobs reached the configured `max_concurrent_jobs` limit. */
    TooManyBackups = 6011, "TOO_MANY_BACKUPS";
    /** An active `QUOTA` interval exceeded one of its configured resource limits (`queries`, `errors`, `result_rows`, `read_rows`, or `execution_time`). */
    QuotaExceeded = 6012, "QUOTA_EXCEEDED";
    /** The user reached their effective `max_concurrent_queries` limit. */
    TooManyConcurrentQueries = 6013, "TOO_MANY_CONCURRENT_QUERIES";
    /** A query read more physical rows than permitted by `max_read_rows`. */
    ReadRowsLimitExceeded = 6014, "READ_ROWS_LIMIT_EXCEEDED";
    /** A query produced more result rows than permitted by `max_result_rows`. */
    ResultRowsLimitExceeded = 6015, "RESULT_ROWS_LIMIT_EXCEEDED";
}

impl ErrorCode {
    /** The stable number, e.g. `1002` for [`UnknownTable`](ErrorCode::UnknownTable). */
    pub const fn number(self) -> u16 {
        self as u16
    }

    /**
     * The category, fixed by the thousands digit of the number.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{ErrorCategory, ErrorCode};
     *
     * assert_eq!(ErrorCode::FormatError.category(), ErrorCategory::Format);
     * assert_eq!(ErrorCode::InternalError.category(), ErrorCategory::Server);
     * ```
     */
    pub const fn category(self) -> ErrorCategory {
        match self.number() / 1000 {
            1 => ErrorCategory::Sql,
            2 => ErrorCategory::Format,
            3 => ErrorCategory::Io,
            4 => ErrorCategory::Constraint,
            5 => ErrorCategory::Server,
            6 => ErrorCategory::ResourceLimit,
            // Unreachable: the registry check below keeps every number in 1000..=6999.
            _ => panic!("error code outside the registry ranges"),
        }
    }
}

// The registry invariants that can be checked at compile time, so a wrong entry
// fails the build instead of a test: numbers strictly ascend (which also makes them
// unique) and stay in the ranges `category` knows.
const _: () = {
    let all = ErrorCode::ALL;
    let mut index = 0;
    while index < all.len() {
        let number = all[index].number();
        assert!(
            number >= 1000 && number <= 6999,
            "error code outside 1000..=6999"
        );
        assert!(
            index == 0 || all[index - 1].number() < number,
            "error codes must strictly ascend"
        );
        index += 1;
    }
};

/** Formats the symbolic name, e.g. `UNKNOWN_TABLE`. */
impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    /**
     * The published identities of active codes, as `(number, name)`. Clients and
     * logs rely on these pairs; changing an active code's name or number fails the
     * identity tests. Adding a code to the registry means adding its pair here too.
     */
    const PUBLISHED: &[(u16, &str)] = &[
        (1000, "SQL_ERROR"),
        (1001, "SYNTAX_ERROR"),
        (1002, "UNKNOWN_TABLE"),
        (1003, "UNKNOWN_COLUMN"),
        (1004, "UNKNOWN_DATABASE"),
        (1005, "UNKNOWN_INDEX"),
        (1006, "UNKNOWN_VIEW"),
        (1008, "UNKNOWN_FUNCTION"),
        (1010, "OBJECT_ALREADY_EXISTS"),
        (1011, "AMBIGUOUS_COLUMN"),
        (1012, "INVALID_ARGUMENT"),
        (1013, "UNSUPPORTED_FEATURE"),
        (1014, "INVALID_TRANSACTION_STATE"),
        (1017, "READ_ONLY"),
        (1018, "TYPE_MISMATCH"),
        (1021, "STRING_TOO_LONG"),
        (1025, "INCORRECT_DATA"),
        (1026, "INCOMPLETE_INPUT"),
        (1027, "COLUMN_COUNT_MISMATCH"),
        (1028, "WRONG_ARGUMENT_COUNT"),
        (1029, "FUNCTION_MISUSE"),
        (1030, "UNKNOWN_WINDOW"),
        (1031, "CIRCULAR_REFERENCE"),
        (1032, "SQL_LIMIT_EXCEEDED"),
        (1033, "INVALID_DEFINITION"),
        (1035, "DEPENDENT_OBJECTS_EXIST"),
        (1036, "DUPLICATE_COLUMN"),
        (1037, "UNKNOWN_TYPE"),
        (1038, "INVALID_TYPE_DEFINITION"),
        (1039, "DATA_TYPE_CANNOT_BE_USED_IN_TABLES"),
        (1040, "ILLEGAL_TYPE_OF_ARGUMENT"),
        (1041, "NO_COMMON_TYPE"),
        (1042, "CANNOT_CONVERT_TYPE"),
        (1043, "CANNOT_PARSE_TEXT"),
        (1044, "UNKNOWN_ELEMENT_OF_ENUM"),
        (1045, "DECIMAL_OVERFLOW"),
        (1046, "TOO_LARGE_STRING_SIZE"),
        (1047, "ILLEGAL_DIVISION"),
        (1048, "UNKNOWN_TIMEZONE"),
        (1049, "SIZES_OF_ARRAYS_DONT_MATCH"),
        (1050, "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY"),
        (1051, "INCORRECT_RESULT_OF_SCALAR_SUBQUERY"),
        (1052, "CANNOT_PARSE_NUMBER"),
        (1053, "CANNOT_PARSE_BOOL"),
        (1054, "CANNOT_PARSE_DATE"),
        (1055, "CANNOT_PARSE_DATETIME"),
        (1056, "CANNOT_PARSE_UUID"),
        (1057, "CANNOT_PARSE_IPV4"),
        (1058, "CANNOT_PARSE_IPV6"),
        (1059, "CANNOT_READ_ARRAY_FROM_TEXT"),
        (1060, "CANNOT_READ_MAP_FROM_TEXT"),
        (1061, "CANNOT_PARSE_INPUT_ASSERTION_FAILED"),
        (1062, "CANNOT_PARSE_QUOTED_STRING"),
        (1063, "UNEXPECTED_DATA_AFTER_PARSED_VALUE"),
        (1064, "ARGUMENT_OUT_OF_BOUND"),
        (1065, "ATTEMPT_TO_READ_AFTER_EOF"),
        (1066, "UNSUPPORTED_COLLATION_LOCALE"),
        (1067, "BAD_COLLATION"),
        (1068, "EXPECTED_ALL_OR_DISTINCT"),
        (1069, "TOO_DEEP_RECURSION"),
        (1070, "INVALID_LIMIT_EXPRESSION"),
        (1071, "UNKNOWN_STORAGE"),
        (1072, "UNKNOWN_INDEX_TYPE"),
        (1073, "UNKNOWN_SETTING"),
        (1074, "INVALID_SETTING_VALUE"),
        (1075, "INVALID_ENGINE_ARGUMENTS"),
        (1078, "TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE"),
        (1079, "UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE"),
        (1085, "SORTING_KEY_NOT_SUPPORTED_BY_ENGINE"),
        (1086, "COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE"),
        (1088, "SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN"),
        (1089, "DUPLICATE_SORTING_KEY_COLUMN"),
        (1090, "PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY"),
        (1091, "TOO_MANY_PARTS"),
        (1092, "ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE"),
        (1093, "READONLY_SETTING"),
        (1094, "SETTING_CONSTRAINT_VIOLATION"),
        (1095, "MERGES_STOPPED"),
        (1096, "ALTER_OF_COLUMN_IS_FORBIDDEN"),
        (1097, "CANNOT_UPDATE_COLUMN"),
        (1098, "UNFINISHED"),
        (1099, "MULTIPLE_ASSIGNMENTS_TO_COLUMN"),
        (1100, "NOT_FOUND_COLUMN_IN_BLOCK"),
        (1103, "TOO_LARGE_ARRAY_SIZE"),
        (2000, "FORMAT_ERROR"),
        (2001, "CHECKSUM_DOESNT_MATCH"),
        (2002, "CANNOT_DECOMPRESS"),
        (2003, "TOO_MANY_UNEXPECTED_DATA_PARTS"),
        (3000, "IO_ERROR"),
        (3002, "DATABASE_IN_USE"),
        (4000, "CONSTRAINT_VIOLATION"),
        (4004, "CHECK_VIOLATION"),
        (5000, "UNKNOWN_ERROR"),
        (5001, "PROTOCOL_ERROR"),
        (5002, "CONFIGURATION_ERROR"),
        (5003, "RESPONSE_TOO_LARGE"),
        (5004, "INTERNAL_ERROR"),
        (5006, "REQUEST_TOO_LARGE"),
        (5007, "AUTHENTICATION_REQUIRED"),
        (5008, "AUTHENTICATION_FAILED"),
        (6001, "QUERY_MEMORY_LIMIT_EXCEEDED"),
        (6002, "SERVER_MEMORY_LIMIT_EXCEEDED"),
        (6003, "TOO_MANY_QUERIES"),
        (6004, "TOO_MANY_CONNECTIONS"),
        (6005, "TIMEOUT_EXCEEDED"),
        (1101, "NOT_AN_AGGREGATE"),
        (1102, "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"),
        (1104, "CANNOT_EXTRACT_TABLE_STRUCTURE"),
        (1105, "CLUSTER_DOESNT_EXIST"),
        (1106, "ACCESS_DENIED"),
        (1107, "UNKNOWN_DICTIONARY"),
        (4005, "UNIQUE_VIOLATION"),
        (4006, "FOREIGN_KEY_VIOLATION"),
        (6006, "TOO_MANY_RETRIES_TO_FETCH_PARTS"),
        (6007, "QUERY_WAS_CANCELLED"),
        (1108, "CONCURRENT_DDL"),
        (1109, "UNKNOWN_PROJECTION"),
        (1110, "TRANSACTION_CONFLICT"),
        (1111, "UNKNOWN_SAVEPOINT"),
        (1112, "UNKNOWN_QUERY_PARAMETER"),
        (1113, "INVALID_PARAMETER_COUNT"),
        (1114, "PREPARED_STATEMENT_ALREADY_EXISTS"),
        (1115, "UNKNOWN_PREPARED_STATEMENT"),
        (1116, "GENERATED_ALWAYS_COLUMN"),
        (1117, "SEQUENCE_EXHAUSTED"),
        (1118, "TOO_MANY_GROUPING_SETS"),
        (1119, "CONFLICT_TARGET_REQUIRED"),
        (1120, "MATERIALIZED_VIEW_CYCLE"),
        (1121, "TRIGGER_RECURSION_LIMIT"),
        (1122, "PROCEDURE_RECURSION_LIMIT"),
        (1123, "PROCEDURE_EXCEPTION"),
        (1124, "NO_DATA_FOUND"),
        (1125, "TOO_MANY_ROWS"),
        (1126, "TOO_MANY_PARTITIONS"),
        (1127, "PARTITIONING_NOT_SUPPORTED_BY_ENGINE"),
        (1128, "UNKNOWN_PARTITION"),
        (1129, "UNKNOWN_NODE"),
        (1130, "NODE_ALREADY_EXISTS"),
        (5009, "NO_METASTORE_QUORUM"),
        (5010, "NOT_METASTORE_LEADER"),
        (5011, "SHARD_FAILOVER_IN_PROGRESS"),
        (5012, "DISTRIBUTED_TX_OUTCOME_UNKNOWN"),
        (3003, "OBJECT_STORAGE_ERROR"),
        (3004, "OBJECT_STORAGE_READ_ONLY"),
        (3005, "UNKNOWN_STORAGE_CONNECTION"),
        (6008, "ASYNC_INSERT_QUEUE_FULL"),
        (6009, "ASYNC_INSERT_TIMEOUT"),
        (1131, "BACKUP_ALREADY_EXISTS"),
        (1132, "BACKUP_NOT_FOUND"),
        (1133, "BACKUP_TABLE_NOT_EMPTY"),
        (1134, "BACKUP_DESTINATION_NOT_ALLOWED"),
        (1135, "BACKUP_SCHEMA_MISMATCH"),
        (2004, "BACKUP_CORRUPTED"),
        (6010, "BACKUP_WAS_CANCELLED"),
        (6011, "TOO_MANY_BACKUPS"),
        (1136, "USER_ALREADY_EXISTS"),
        (1137, "UNKNOWN_USER"),
        (1138, "ROLE_ALREADY_EXISTS"),
        (1139, "UNKNOWN_ROLE"),
        (1140, "ROLE_CYCLE"),
        (1142, "INVALID_ACCESS_OPERATION"),
        (5013, "ACCOUNT_DISABLED"),
        (5014, "SEARCH_SNAPSHOT_EXPIRED"),
        (1143, "ROW_POLICY_ALREADY_EXISTS"),
        (1144, "UNKNOWN_ROW_POLICY"),
        (1145, "SETTINGS_PROFILE_ALREADY_EXISTS"),
        (1146, "UNKNOWN_SETTINGS_PROFILE"),
        (1147, "SETTINGS_PROFILE_CYCLE"),
        (1148, "QUOTA_ALREADY_EXISTS"),
        (1149, "UNKNOWN_QUOTA"),
        (4007, "ROW_POLICY_VIOLATION"),
        (6012, "QUOTA_EXCEEDED"),
        (6013, "TOO_MANY_CONCURRENT_QUERIES"),
        (6014, "READ_ROWS_LIMIT_EXCEEDED"),
        (6015, "RESULT_ROWS_LIMIT_EXCEEDED"),
        (2005, "INCOMPATIBLE_FORMAT_VERSION"),
        (5015, "INCOMPATIBLE_PROTOCOL_VERSION"),
        (5016, "CLUSTER_UPGRADE_BLOCKED"),
    ];

    #[test]
    fn every_published_pair_is_in_the_registry() {
        for &(number, name) in PUBLISHED {
            let code = ErrorCode::from_number(number)
                .unwrap_or_else(|| panic!("{number} {name} was removed"));
            assert_eq!(code.name(), name, "code {number} was renamed");
            assert_eq!(code.number(), number);
        }
    }

    #[test]
    fn every_registry_code_is_published() {
        let published: HashSet<(u16, &str)> = PUBLISHED.iter().copied().collect();
        for &code in ErrorCode::ALL {
            assert!(
                published.contains(&(code.number(), code.name())),
                "{} {} is missing from PUBLISHED; append it there",
                code.number(),
                code.name()
            );
        }
        assert_eq!(ErrorCode::ALL.len(), PUBLISHED.len());
    }

    #[test]
    fn names_and_numbers_are_unique() {
        let mut numbers = HashSet::new();
        let mut names = HashSet::new();
        let codes = ErrorCode::ALL
            .iter()
            .map(|code| (code.number(), code.name()));
        for (number, name) in codes {
            assert!(numbers.insert(number), "number {number} is used twice");
            assert!(names.insert(name), "name {name} is used twice");
        }
    }

    #[test]
    fn name_is_the_variant_in_screaming_snake_case() {
        for &code in ErrorCode::ALL {
            let variant = format!("{code:?}");
            let mut expected = String::new();
            for (index, character) in variant.char_indices() {
                if character.is_ascii_uppercase() && index != 0 {
                    expected.push('_');
                }
                expected.push(character.to_ascii_uppercase());
            }
            assert_eq!(code.name(), expected, "{variant}");
        }
    }

    #[test]
    fn category_follows_the_thousands_digit() {
        for &code in ErrorCode::ALL {
            let expected = match code.number() {
                1000..=1999 => ErrorCategory::Sql,
                2000..=2999 => ErrorCategory::Format,
                3000..=3999 => ErrorCategory::Io,
                4000..=4999 => ErrorCategory::Constraint,
                5000..=5999 => ErrorCategory::Server,
                _ => ErrorCategory::ResourceLimit,
            };
            assert_eq!(code.category(), expected, "{code}");
        }
    }

    #[test]
    fn success_and_unknown_numbers_are_not_codes() {
        assert_eq!(ErrorCode::from_number(0), None);
        assert_eq!(ErrorCode::from_number(u16::MAX), None);
        assert_eq!(ErrorCode::from_number(999), None);
    }

    #[test]
    fn all_round_trips_through_from_number() {
        for &code in ErrorCode::ALL {
            assert_eq!(ErrorCode::from_number(code.number()), Some(code));
            assert_eq!(code.to_string(), code.name());
        }
    }
}
