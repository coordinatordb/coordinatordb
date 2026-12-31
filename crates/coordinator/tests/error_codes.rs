/*! Active error codes are asserted through SQL at the cause, with every registered code accounted for. */

use coordinator::{Connection, Error, ErrorCategory, ErrorCode, Value};
use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_engine::{EngineRegistry, builtin_registry};
use coordinator_sql::{CreateIndex, Literal, NumberValue, StorageClause};
use coordinator_storage::{
    EngineState, IndexKind, ReadCtx, ScanCursor, ScanRequest, StorageEngine, StorageTable,
    invalid_setting_value, no_arguments, unknown_setting,
};
use coordinator_types::DataType;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const FIXTURE: &str = "
    SET wait_for_mutations = 2;
    CREATE TABLE t(id Int64, name String, qty Nullable(Int64), CONSTRAINT qty_valid CHECK qty >= 0) ENGINE = MemoryStore;
    INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 2);
    CREATE TABLE r(x String) ENGINE = MemoryStore;
    INSERT INTO r VALUES ('one'), ('two');
    CREATE TABLE c(id Int64, pid Nullable(Int64)) ENGINE = MemoryStore;
    INSERT INTO c VALUES (1, 1);
    CREATE TABLE g(a Int64, b Int64 ALIAS (a + 1)) ENGINE = MemoryStore;
    INSERT INTO g(a) VALUES (1);
    CREATE TABLE ga(a Int64, b Int64 REALIZED (a + 1)) ENGINE = MemoryStore;
    CREATE TABLE w(k String PRIMARY KEY, v Nullable(Int64));
    INSERT INTO w VALUES ('k', 1);
    CREATE VIEW v AS SELECT id, name FROM t;
    CREATE TABLE nest(id Int64, n Nested(a UInt8, b String)) ENGINE = MemoryStore;
    INSERT INTO nest VALUES (1, [1], ['x']);
    CREATE TABLE st(k Nullable(Int64), s AggregateFunction(sum, UInt64)) ENGINE = MemoryStore;
    INSERT INTO st SELECT 1, sumState(to_uint64(id)) FROM t;
    CREATE TABLE mc(k Int64, v String) ENGINE = ColumnStore ORDER BY k SETTINGS part_limit = 1;
    SYSTEM STOP MERGES mc;
    INSERT INTO mc VALUES (1, 'a');
    CREATE TABLE mcp(p Int64, k Int64) ENGINE = ColumnStore PARTITION BY p ORDER BY k SETTINGS max_partitions_per_insert_block = 2;
    CREATE TABLE mcfail(k Int64, v String) ENGINE = ColumnStore ORDER BY k;
    INSERT INTO mcfail VALUES (1, 'bad');
    CREATE TABLE mem(k Int64) ENGINE = MemoryStore SETTINGS max_rows = 10;
    INSERT INTO mem VALUES (1), (2);
    CREATE TABLE mcg(k Int64, a Int64, f Int64 REALIZED (a * 2)) ENGINE = ColumnStore ORDER BY k;
    CREATE TABLE mck(a Int64, k Int64 REALIZED (a * 2)) ENGINE = ColumnStore ORDER BY k;
    CREATE TABLE memb(k Int64) ENGINE = MemoryStore;
    INSERT INTO memb VALUES (1);
    ALTER TABLE memb ADD COLUMN b Int64;
    CREATE TABLE uk(id UInt64 UNIQUE, name String) ENGINE = MemoryStore;
    INSERT INTO uk VALUES (1, 'one');
    CREATE TABLE fk(pid UInt64, FOREIGN KEY (pid) REFERENCES uk(id)) ENGINE = MemoryStore;
    CREATE TABLE secret(id UInt64) ENGINE = MemoryStore;
    CREATE TABLE id_always(id Int64 GENERATED ALWAYS AS IDENTITY, v String) ENGINE = MemoryStore;
    CREATE SEQUENCE seq_exhausted MINVALUE 1 MAXVALUE 1 START WITH 1 NO CYCLE;
    SELECT nextval('seq_exhausted');
    CREATE USER default WITH PASSWORD 'defaultpass' ADMIN;
    CREATE USER _rbac_u1 WITH PASSWORD 'u1pass';
    CREATE ROLE _rbac_r1;
    CREATE ROLE _rbac_r2;
    GRANT _rbac_r1 TO _rbac_r2;
    CREATE ROW POLICY _rbac_rp1 ON t USING (id > 0) TO _rbac_u1;
    CREATE ROW POLICY _rbac_rp2 ON t USING (id > 1) TO _rbac_u1;
    CREATE SETTINGS PROFILE _rbac_sp1 SETTINGS max_workers = 2;
    CREATE SETTINGS PROFILE _rbac_sp2 INHERIT _rbac_sp1;
    CREATE QUOTA _rbac_q1 FOR INTERVAL 1 MINUTE MAX queries = 10 TO _rbac_u1;
    CREATE QUOTA _rbac_q2 FOR INTERVAL 1 MINUTE MAX queries = 20 TO _rbac_u1;
";

const FIXTURE_ROWS: &[&str] = &[
    "SELECT * FROM t ORDER BY id",
    "SELECT * FROM r ORDER BY x",
    "SELECT * FROM c ORDER BY id",
    "SELECT a, b FROM g ORDER BY a",
    "SELECT * FROM w ORDER BY k",
    "SELECT * FROM nest ORDER BY id",
    "SELECT * FROM mc ORDER BY k",
    "SELECT * FROM mcp ORDER BY p, k",
    "SELECT * FROM mem ORDER BY k",
    "SELECT * FROM memb ORDER BY k",
    "SELECT * FROM uk ORDER BY id",
    "SELECT * FROM fk ORDER BY pid",
];

struct ExceptSecret;

impl coordinator_engine::SelectAccess for ExceptSecret {
    fn table_allowed(&self, _user: &str, _database: &str, object: &str) -> bool {
        object != "secret"
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }
}

struct Case {
    code: ErrorCode,
    sql: String,
    cleanup: &'static str,
}

fn case(code: ErrorCode, sql: impl Into<String>) -> Case {
    Case {
        code,
        sql: sql.into(),
        cleanup: "",
    }
}

fn cases() -> Vec<Case> {
    use ErrorCode::*;
    let deep_expr = format!(
        "ALTER TABLE t UPDATE qty = {}1{} WHERE 1",
        "(".repeat(1001),
        ")".repeat(1001)
    );
    let many_terms = format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(500));
    let many_tables = format!(
        "ALTER TABLE t DELETE WHERE id IN (SELECT 1 FROM {})",
        (0..65)
            .map(|i| format!("t AS j{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    vec![
        case(NotAnAggregate, "SELECT id, max(qty) FROM t"),
        case(NotAnAggregate, "SELECT name FROM t GROUP BY qty"),

        case(AccessDenied, "SELECT * FROM secret"),
        case(AccessDenied, "SELECT count() FROM secret"),
        case(UniqueViolation, "INSERT INTO uk VALUES (1, 'again')"),
        case(UniqueViolation, "INSERT INTO uk VALUES (2, 'a'), (2, 'b')"),
        case(ForeignKeyViolation, "INSERT INTO fk VALUES (999)"),
        case(ForeignKeyViolation, "INSERT INTO fk VALUES (1000)"),
        case(
            GeneratedAlwaysColumn,
            "INSERT INTO id_always(id, v) VALUES (1, 'x')",
        ),
        case(
            GeneratedAlwaysColumn,
            "INSERT INTO id_always VALUES (1, 'x')",
        ),
        case(SequenceExhausted, "SELECT nextval('seq_exhausted')"),
        case(SequenceExhausted, "SELECT nextval('seq_exhausted') FROM t"),

        case(TypeMismatch, "SELECT 1 = 'x'"),
        case(TypeMismatch, "SELECT array_expand_rows(NULL)"),
        case(IllegalTypeOfArgument, "SELECT array_expand_rows([])"),
        case(StringTooLong, "SELECT printf('%1000000000d', 1)"),
        case(StringTooLong, "SELECT printf('%1000000000s', 'x')"),
        case(UnknownDictionary, "SELECT * FROM dictionary('missing')"),
        case(UnknownDictionary, "SHOW CREATE DICTIONARY missing"),
        case(UnknownProjection, "ALTER TABLE mc DROP PROJECTION absent"),
        case(UnknownProjection, "ALTER TABLE mc REALIZE PROJECTION absent"),
        case(UnknownIndex, "DROP INDEX absent ON w"),
        case(UnknownIndex, "DROP INDEX another ON mcg"),
        case(InvalidArgument, "ALTER TABLE t ADD COLUMN key Int64 PRIMARY KEY"),
        case(FunctionThrowIfValueIsNonZero, "SELECT throw_if(1)"),
        case(FunctionThrowIfValueIsNonZero, "SELECT throw_if(1, 'custom')"),
        case(TooLargeArraySize, "SELECT groupArrayInsertAt(number, 16777215) FROM numbers(2)"),
        case(TooLargeArraySize, "SELECT groupArrayInsertAtState(number, 16777215) FROM numbers(2)"),
        case(TooManyRetriesToFetchParts, "SELECT * FROM loop(numbers(0)) LIMIT 1"),
        case(TooManyRetriesToFetchParts, "SELECT * FROM loop(null('x UInt8')) LIMIT 1"),
        case(CannotExtractTableStructure, "SELECT * FROM merge('default', 'absent_merge_table')"),
        case(CannotExtractTableStructure, "SELECT * FROM format(csv, '')"),
        case(DuplicateColumn, "SELECT * FROM format(csv_with_column_names, 'a,a\\n1,2')"),
        case(IncorrectData, "SELECT * FROM format(csv_with_column_names, 'a,\\n1,2')"),
        case(ColumnCountMismatch, "SELECT * FROM format(csv_with_column_names, 'a,b\\n1')"),
        case(FormatError, "SELECT * FROM format(csv_with_column_names, 'a String', 'a\\n\"x')"),
        case(FormatError, "SELECT * FROM format(binary_rows, 't Tuple()', x'00')"),
        case(CannotExtractTableStructure, "SELECT * FROM format(binary_column_blocks, x'')"),
        case(DuplicateColumn, "SELECT * FROM format(binary_column_blocks, x'020001610555496e743801610555496e7438')"),
        case(IncorrectData, "SELECT * FROM format(binary_column_blocks, 'other UInt8', x'010001610555496e7438')"),
        case(FormatError, "SELECT * FROM format(binary_column_blocks, x'ffffffffffffffffffff')"),
        case(FormatError, "SELECT * FROM format(binary_column_blocks, x'0100016103626164')"),
        case(AttemptToReadAfterEof, "SELECT * FROM format(binary_column_blocks, 'id UInt8', x'01')"),
        case(UnsupportedFeature, "SELECT * FROM format(binary_column_blocks, x'01000573746174651e41676772656761746546756e6374696f6e2873756d2c2055496e74363429')"),
        case(ClusterDoesntExist, "SELECT * FROM fileCluster('absent_cluster', 'x.csv', 'csv', 'a UInt8')"),
        case(ClusterDoesntExist, "SELECT * FROM fileCluster('another_absent_cluster', 'x.csv', 'csv', 'a UInt8')"),
        case(ClusterDoesntExist, "SELECT * FROM s3Cluster('absent_cluster', 's3://b/x.csv', 'csv', 'a UInt8')"),
        case(ClusterDoesntExist, "SELECT * FROM r2Cluster('absent_cluster', 'r2://b/x.csv', 'csv', 'a UInt8')"),
        case(UnknownStorageConnection, "SELECT * FROM s3('missing_conn', 'x.parquet')"),
        case(UnknownStorageConnection, "SELECT * FROM r2('missing_conn', 'x.parquet')"),
        case(AccessDenied, "SELECT * FROM s3('s3://b/x.csv', 'csv', 'a UInt8', SETTINGS credentials_from_env = 1)"),
        case(InvalidArgument, "SELECT * FROM url('file:///tmp/events.csv', 'csv', 'a UInt8')"),
        case(InvalidArgument, "SELECT groupArraySorted(0)(id) FROM t"),
        case(InvalidArgument, "SELECT groupArrayLast(id) FROM t"),
        case(InvalidArgument, "SELECT sumMapWithOverflow(['a'], [1, 2])"),
        case(
            InvalidArgument,
            "SELECT sumMapWithOverflowMerge(CAST(hex_decode('010161FA') AS AggregateFunction(2, sumMapWithOverflow, Array(String), Array(UInt8))))",
        ),
        case(
            InvalidArgument,
            "SELECT quantileDeterministicMerge(CAST(hex_decode('0100000000000000010000000000000005000000000000002CCBC2340000000000') AS AggregateFunction(2, quantileDeterministic, UInt64, UInt64)))",
        ),
        case(
            InvalidArgument,
            "SELECT nonNegativeDerivative(id, to_date(id)) OVER (ORDER BY id) FROM t",
        ),
        case(IllegalTypeOfArgument, "SELECT throw_if(1, x) FROM r"),
        case(IllegalTypeOfArgument, "SELECT regex_extract('abc', x) FROM r"),
        case(IllegalTypeOfArgument, "SELECT regex_extract_groups('abc', x) FROM r"),
        case(IllegalTypeOfArgument, "SELECT left_pad('a', 3, x) FROM r"),
        case(ArgumentOutOfBound, "SELECT bit_shift_left(1, -1)"),
        case(IncorrectData, "SELECT base64_decode('aGVsbG8')"),
        case(ArgumentOutOfBound, "SELECT uniqCombined(11)(id) FROM t"),
        case(WrongArgumentCount, "SELECT quantiles(id) FROM t"),
        case(ArgumentOutOfBound, "SELECT topK(0)(id) FROM t"),
        case(IllegalTypeOfArgument, "SELECT topKWeighted(2)('x', 1.5)"),
        case(InvalidArgument, "SELECT topK(1, 1, 'wrong')(id) FROM t"),
        case(FormatError, "SELECT CAST(hex_decode('01') AS AggregateFunction(uniqTheta, UInt64))"),
        case(InvalidArgument, "ALTER TABLE t MODIFY COLUMN id Int64 PRIMARY KEY"),
        case(InvalidDefinition, "CREATE TABLE x(a Int64, PRIMARY KEY (a), PRIMARY KEY (a))"),
        case(InvalidDefinition, "CREATE TABLE x(a Int64 PRIMARY KEY) PRIMARY KEY a"),
        case(DependentObjectsExist, "ALTER TABLE g DROP COLUMN a"),
        case(UnknownColumn, "ALTER TABLE t DROP COLUMN qty"),
        case(DependentObjectsExist, "ALTER TABLE ga DROP COLUMN a"),
        case(UnknownStorage, "CREATE TABLE x(a Int64) ENGINE = UnknownEngine"),
        case(InvalidEngineArguments, "CREATE TABLE x(a Int64) ENGINE = MemoryStore(1)"),
        case(InvalidEngineArguments, "CREATE TABLE x(a Int64) ENGINE = MemoryStore('x')"),
        case(SortingKeyNotSupportedByEngine, "CREATE TABLE x(a Int64) ENGINE = MemoryStore PRIMARY KEY a"),
        case(SortingKeyNotSupportedByEngine, "CREATE TABLE x(a Int64) ENGINE = MemoryStore ORDER BY a"),
        case(UnknownSetting, "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS absent = 1"),
        case(CheckViolation, "INSERT INTO t VALUES (3, 'c', NULL)"),
        case(ReadOnly, "INSERT INTO mcg(k, a, f) VALUES (1, 2, 4)"),
        case(
            BackupDestinationNotAllowed,
            "BACKUP TABLE t TO File('/tmp/coordinator_denied_backup')",
        ),
        case(
            BackupDestinationNotAllowed,
            "BACKUP TABLE t TO Disk('default', 'denied_backup')",
        ),
        case(BackupNotFound, "KILL BACKUP 'nonexistent-backup-job-1'"),
        case(BackupNotFound, "KILL BACKUP 'nonexistent-backup-job-2'"),
        case(ReadOnly, "INSERT INTO mck(a, k) VALUES (1, 2)"),

        case(SyntaxError, "SELEC 1"),
        case(SyntaxError, "DELETE t"),
        case(SyntaxError, "CREATE TABLE typed(a Int8 NULL NOT NULL)"),
        case(SyntaxError, "SELECT CAST(1 AS 'Int8')"),

        case(SyntaxError, "SHOW TEMPORARY TABLES FROM default"),
        case(UnknownTable, "SELECT * FROM nope"),
        case(UnknownTable, "INSERT INTO nope VALUES (1)"),
        case(UnknownTable, "DROP TABLE nope"),

        case(UnknownTable, "SELECT * FROM system.nope"),
        case(UnknownTable, "SELECT * FROM system.Table_catalog"),
        case(UnknownTable, "INSERT INTO system.nope VALUES (1)"),
        case(UnknownTable, "DESCRIBE nope"),
        case(UnknownTable, "SHOW CREATE TABLE nope"),
        case(UnknownTable, "SHOW CREATE TEMPORARY TABLE t"),
        case(UnknownColumn, "SELECT nope FROM t"),
        case(UnknownColumn, "ALTER TABLE t UPDATE nope = 1 WHERE 1"),
        case(UnknownColumn, "INSERT INTO t(nope) VALUES (1)"),
        case(UnknownColumn, "SELECT name.zz FROM t"),
        case(UnknownColumn, "ALTER TABLE t UPDATE qty = 1 WHERE qty.size0 = 1"),
        case(UnknownColumn, "CREATE TABLE x(a Int64) ENGINE = ColumnStore ORDER BY (a, nope)"),
        case(UnknownDatabase, "SELECT * FROM aux.t"),

        case(UnknownDatabase, "CREATE TABLE aux.created(a Int64 NULL)"),

        case(UnknownDatabase, "SELECT * FROM SYSTEM.table_catalog"),
        case(UnknownDatabase, "SHOW TABLES FROM aux"),
        case(UnknownDatabase, "SHOW CREATE DATABASE aux"),
        case(UnknownDatabase, "DESCRIBE aux.t"),
        case(UnknownView, "DROP VIEW nope"),
        case(UnknownView, "DROP VIEW default.nope"),
        case(UnknownView, "SHOW CREATE VIEW t"),
        case(UnknownView, "DROP VIEW system.nope"),

        case(UnknownFunction, "SELECT nope(1)"),
        case(UnknownFunction, "SELECT * FROM nope_tvf(1)"),
        case(UnknownFunction, "ALTER TABLE t UPDATE name = nope(name) WHERE 1"),
        case(UnknownFunction, "CREATE TABLE typed(a AggregateFunction(nope, UInt8))"),
        case(UnknownFunction, "SELECT nopeState(qty) FROM t"),

        case(ObjectAlreadyExists, "CREATE TABLE t(a Int64 NULL)"),

        case(ObjectAlreadyExists, "CREATE VIEW v AS SELECT 1"),

        case(AmbiguousColumn, "SELECT id FROM t, c"),
        case(AmbiguousColumn, "ALTER TABLE t DELETE WHERE id IN (SELECT id FROM t, c)"),

        case(NotAnAggregate, "SELECT name, row_number() OVER () FROM t GROUP BY qty"),
        case(
            TooManyGroupingSets,
            "SELECT count(*) FROM (SELECT 1 c1, 2 c2, 3 c3, 4 c4, 5 c5, 6 c6, 7 c7) GROUP BY CUBE(c1, c2, c3, c4, c5, c6, c7)",
        ),
        case(
            TooManyGroupingSets,
            "SELECT count(*) FROM (SELECT 1 c1, 2 c2, 3 c3, 4 c4, 5 c5, 6 c6, 7 c7) GROUP BY CUBE(c1, c2, c3, c4), CUBE(c5, c6, c7)",
        ),
        case(
            ConflictTargetRequired,
            "INSERT INTO t (id, name, qty) VALUES (1, 'a', 1) ON CONFLICT DO UPDATE SET qty = excluded.qty",
        ),
        case(
            ConflictTargetRequired,
            "INSERT INTO t (id, name, qty) VALUES (1, 'a', 1) ON CONFLICT DO NOTHING",
        ),

        case(InvalidTransactionState, "COMMIT"),
        case(InvalidTransactionState, "ROLLBACK"),
        case(InvalidTransactionState, "SAVEPOINT sp"),
        Case {
            code: InvalidTransactionState,
            sql: "BEGIN; BEGIN".into(),
            cleanup: "ROLLBACK",
        },
        Case {
            code: UnknownSavepoint,
            sql: "BEGIN; ROLLBACK TO SAVEPOINT missing_sp".into(),
            cleanup: "ROLLBACK",
        },
        Case {
            code: UnknownSavepoint,
            sql: "BEGIN; RELEASE SAVEPOINT missing_sp".into(),
            cleanup: "ROLLBACK",
        },
        case(UnknownQueryParameter, "SELECT $1"),
        case(UnknownQueryParameter, "SELECT :missing"),
        case(UnknownPreparedStatement, "EXECUTE no_such_stmt"),
        case(UnknownPreparedStatement, "DEALLOCATE no_such_stmt"),
        Case {
            code: InvalidParameterCount,
            sql: "PREPARE p_cnt(Int64) AS SELECT $1; EXECUTE p_cnt(1, 2)".into(),
            cleanup: "DEALLOCATE ALL",
        },
        Case {
            code: InvalidParameterCount,
            sql: "PREPARE p_cnt2(Int64) AS SELECT $1; EXECUTE p_cnt2".into(),
            cleanup: "DEALLOCATE ALL",
        },
        Case {
            code: PreparedStatementAlreadyExists,
            sql: "PREPARE p_dup AS SELECT 1; PREPARE p_dup AS SELECT 2".into(),
            cleanup: "DEALLOCATE ALL",
        },
        Case {
            code: PreparedStatementAlreadyExists,
            sql: "PREPARE p_dup2(Int64) AS SELECT $1; PREPARE p_dup2(Int64) AS SELECT $1 + 1".into(),
            cleanup: "DEALLOCATE ALL",
        },
        case(UnsupportedFeature, "INSERT INTO v VALUES (9, 'z')"),
        case(UnsupportedFeature, "ALTER TABLE v DELETE WHERE 1"),

        case(ReadOnly, "INSERT INTO system.table_catalog(object_name) VALUES ('x')"),
        case(ReadOnly, "ALTER TABLE system.data_parts UPDATE row_count = 0 WHERE 1"),
        case(ReadOnly, "ALTER TABLE system.column_catalog DELETE WHERE 1"),
        case(ReadOnly, "ALTER TABLE system.table_catalog ADD COLUMN q UInt8"),
        case(ReadOnly, "RENAME TABLE system.table_catalog TO t2"),
        case(ReadOnly, "OPTIMIZE TABLE system.data_parts"),
        case(ReadOnly, "DROP TABLE system.table_catalog"),


        case(TypeMismatch, "SELECT id FROM t WHERE id = 'x'"),

        case(IncorrectData, "SELECT CAST('{\"a\":' AS JSON)"),
        case(IncorrectData, "ALTER TABLE t UPDATE name = to_string(CAST('{\"a\":\"x\"}' AS JSON(a UInt8))) WHERE id = 1"),
        case(IncompleteInput, "SELECT 'abc"),
        case(IncompleteInput, "SELECT * FROM"),
        case(IncompleteInput, "INSERT INTO t VALUES ("),
        case(ColumnCountMismatch, "INSERT INTO t VALUES (1, 2)"),
        case(ColumnCountMismatch, "SELECT 1 UNION ALL SELECT 1, 2"),
        case(WrongArgumentCount, "SELECT abs()"),

        case(WrongArgumentCount, "ALTER TABLE t UPDATE name = upper() WHERE 1"),
        case(FunctionMisuse, "SELECT * FROM t WHERE count(*) > 0"),
        case(FunctionMisuse, "ALTER TABLE t UPDATE qty = sum(qty) WHERE 1"),

        case(FunctionMisuse, "SELECT sumStateState(qty) FROM t"),

        case(UnknownWindow, "SELECT sum(qty) OVER nope FROM t"),
        case(UnknownWindow, "SELECT row_number() OVER (nope ORDER BY id) FROM t"),
        case(CircularReference, "CREATE TABLE x(a Int32, b ALIAS (b + 1))"),
        case(CircularReference, "CREATE TABLE x(a Int64 DEFAULT b, b Int64 DEFAULT a)"),
        case(
            MaterializedViewCycle,
            "CREATE MATERIALIZED VIEW mv_self TO r AS SELECT x FROM r",
        ),
        Case {
            code: MaterializedViewCycle,
            sql: "CREATE TABLE _mv_a (x Int64) ENGINE = MemoryStore; CREATE TABLE _mv_b (x Int64) ENGINE = MemoryStore; CREATE MATERIALIZED VIEW _mv_ab TO _mv_b AS SELECT x FROM _mv_a; CREATE MATERIALIZED VIEW _mv_ba TO _mv_a AS SELECT x FROM _mv_b".into(),
            cleanup: "DROP MATERIALIZED VIEW IF EXISTS _mv_ab SYNC; DROP TABLE IF EXISTS _mv_b; DROP TABLE IF EXISTS _mv_a",
        },
        case(SqlLimitExceeded, deep_expr),
        case(SqlLimitExceeded, many_terms),
        case(SqlLimitExceeded, many_tables),

        case(DuplicateColumn, "CREATE TABLE twice(a Int64 NULL,  a Int64 NULL)"),
        case(DuplicateColumn, "INSERT INTO t(name, name) VALUES ('x', 'y')"),
        case(DuplicateColumn, "ALTER TABLE t ADD COLUMN name Int64 NULL"),
        case(UnknownType, "CREATE TABLE typed(a int32 NULL)"),
        case(UnknownType, "ALTER TABLE t ADD COLUMN u Nope NULL"),
        case(UnknownType, "SELECT CAST(1 AS Nope)"),
        case(InvalidTypeDefinition, "CREATE TABLE typed(a Decimal(77, 2) NULL)"),
        case(InvalidTypeDefinition, "CREATE TABLE typed(a Nullable(Int8) NULL)"),
        case(InvalidTypeDefinition, "CREATE TABLE typed(a Array(Int8) NULL)"),
        case(InvalidTypeDefinition, "CREATE TABLE typed(a LowCardinality(Decimal(9, 2)))"),
        case(InvalidTypeDefinition, "SELECT CAST('a' AS LowCardinality(Array(String)))"),
        case(InvalidTypeDefinition, "ALTER TABLE t UPDATE name = CAST(name AS FixedString(0)) WHERE 1"),
        case(InvalidTypeDefinition, "CREATE TABLE typed(a SimpleAggregateFunction(sum, UInt8))"),
        case(InvalidArgument, "SELECT CAST('' AS AggregateFunction(sum(1), UInt64))"),
        case(InvalidTypeDefinition, "CREATE TABLE typed(j JSON(SKIP REGEXP '['))"),
        case(InvalidTypeDefinition, "SELECT CAST('{}' AS JSON(a.b UInt8, SKIP a))"),
        case(DataTypeCannotBeUsedInTables, "CREATE TABLE typed(a Nothing NULL)"),
        case(DataTypeCannotBeUsedInTables, "ALTER TABLE t ADD COLUMN u Array(Nullable(Nothing))"),
        case(IllegalTypeOfArgument, "CREATE TABLE typed(a Nullable(Int64) PRIMARY KEY)"),
        case(IllegalTypeOfArgument, "CREATE TABLE typed(a Int64 NULL,  PRIMARY KEY(a))"),

        case(IllegalTypeOfArgument, "CREATE TABLE typed(a Nullable(Int64)) ENGINE = ColumnStore ORDER BY a"),

        case(IllegalTypeOfArgument, "SELECT toTypeName(name + 1) FROM t"),
        case(IllegalTypeOfArgument, "CREATE TABLE typed(a AggregateFunction(sum, String))"),
        case(IllegalTypeOfArgument, "SELECT sumMerge(qty) FROM t"),
        case(IllegalTypeOfArgument, "SELECT finalize_aggregation(qty) FROM t"),
        case(IllegalTypeOfArgument, "SELECT k FROM st ORDER BY s"),
        case(IllegalTypeOfArgument, "SELECT max(s) FROM st"),
        case(IllegalTypeOfArgument, "SELECT (id, name).:Int64 FROM t"),
        case(IllegalTypeOfArgument, "SELECT [id].size0 FROM t"),
        case(NoCommonType, "SELECT toTypeName(k) FROM w JOIN (SELECT 1 AS k) AS z USING (k)"),
        case(
            NoCommonType,
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT 'a' FROM n WHERE x < 0) SELECT toTypeName(x) FROM n",
        ),
        case(UnknownTimezone, "CREATE TABLE typed(a DateTime('Mars/Olympus') NULL)"),
        case(UnknownTimezone, "SELECT CAST(1 AS DateTime64(3, 'Nope/Zone'))"),
        case(SuspiciousTypeForLowCardinality, "CREATE TABLE typed(a LowCardinality(Int8))"),
        case(SuspiciousTypeForLowCardinality, "ALTER TABLE t ADD COLUMN u LowCardinality(Float32)"),
        case(SuspiciousTypeForLowCardinality, "CREATE TABLE typed(a LowCardinality(Nullable(Date)))"),
        case(IncorrectResultOfScalarSubquery, "SELECT (SELECT [1] WHERE 0)"),
        case(IncorrectResultOfScalarSubquery, "SELECT id FROM t WHERE (SELECT [id] FROM t WHERE id < 0) = [1]"),
        case(CannotParseNumber, "SELECT CAST('x' AS Float64)"),
        case(CannotParseNumber, "SELECT CAST('-1' AS UInt8)"),
        case(CannotParseNumber, "SELECT CAST(name AS Float64) FROM t"),
        case(CannotParseNumber, "ALTER TABLE t UPDATE id = '+' WHERE id = 1"),
        case(CannotParseBool, "SELECT CAST('x' AS Bool)"),
        case(CannotParseBool, "SELECT CAST('[2]' AS Array(Bool))"),
        case(CannotParseBool, "SELECT CAST(name AS Bool) FROM t"),
        case(CannotParseDate, "SELECT CAST('x' AS Date)"),
        case(CannotParseDate, "SELECT CAST('x' AS Date32)"),
        case(CannotParseDate, "SELECT CAST(name AS Date) FROM t"),
        case(CannotParseDatetime, "SELECT CAST('x' AS DateTime)"),
        case(CannotParseDatetime, "SELECT CAST('2024-02-30' AS DateTime64(3))"),
        case(CannotParseDatetime, "SELECT CAST('x' AS Time)"),
        case(CannotParseDatetime, "SELECT CAST(name AS DateTime) FROM t"),
        case(CannotParseUuid, "SELECT CAST('x' AS UUID)"),
        case(CannotParseUuid, "SELECT to_uuid('61f0c404')"),
        case(CannotParseUuid, "SELECT CAST(name AS UUID) FROM t"),
        case(CannotParseIpv4, "SELECT CAST('1.2.3' AS IPv4)"),
        case(CannotParseIpv4, "SELECT to_ipv4('x')"),
        case(CannotParseIpv4, "SELECT CAST(name AS IPv4) FROM t"),
        case(CannotParseIpv6, "SELECT CAST('g::' AS IPv6)"),
        case(CannotParseIpv6, "SELECT to_ipv6('1::2::3')"),
        case(CannotParseIpv6, "SELECT CAST(name AS IPv6) FROM t"),
        case(CannotReadArrayFromText, "SELECT CAST('x' AS Array(UInt8))"),
        case(CannotReadArrayFromText, "SELECT CAST('[1 2]' AS Array(UInt8))"),
        case(CannotReadArrayFromText, "SELECT CAST(name AS Array(String)) FROM t"),
        case(CannotReadMapFromText, "SELECT CAST('[{1:2 3:4}]' AS Array(Map(UInt8, UInt8)))"),
        case(CannotReadMapFromText, "SELECT CAST('[{''a'': 1; ''b'': 2}]' AS Array(Map(String, UInt8)))"),
        case(CannotReadMapFromText, "SELECT CAST('[{1:2 ' || name || '}]' AS Array(Map(UInt8, UInt8))) FROM t"),
        case(CannotParseInputAssertionFailed, "SELECT CAST('(1' AS Tuple(UInt8, UInt8))"),
        case(CannotParseInputAssertionFailed, "SELECT CAST('[1' AS Array(UInt8))"),
        case(CannotParseInputAssertionFailed, "SELECT CAST('[''2024-01-01x'']' AS Array(Date))"),
        case(CannotParseInputAssertionFailed, "SELECT CAST(name AS Tuple(String)) FROM t"),
        case(CannotParseQuotedString, "SELECT CAST('[x]' AS Array(String))"),
        case(CannotParseQuotedString, "SELECT CAST('[''a' AS Array(String))"),
        case(CannotParseQuotedString, "SELECT CAST('[' || name || ']' AS Array(String)) FROM t"),
        case(UnexpectedDataAfterParsedValue, "SELECT CAST('[1]x' AS Array(UInt8))"),
        case(UnexpectedDataAfterParsedValue, "SELECT CAST('(1, 2) ' AS Tuple(UInt8, UInt8))"),
        case(UnexpectedDataAfterParsedValue, "SELECT CAST('[1]' || name AS Array(UInt8)) FROM t"),
        case(ArgumentOutOfBound, "SELECT tuple_element((1, 2), 3)"),
        case(ArgumentOutOfBound, "SELECT (id, name).3 FROM t"),
        case(ArgumentOutOfBound, "SELECT substring(name, 2, -9223372036854775807 - id) FROM t"),
        case(AttemptToReadAfterEof, "SELECT CAST('' AS Int32)"),
        case(AttemptToReadAfterEof, "SELECT CAST('' AS Decimal(9, 2))"),
        case(AttemptToReadAfterEof, "SELECT id FROM t WHERE id = ''"),
        case(AttemptToReadAfterEof, "ALTER TABLE t UPDATE id = '' WHERE id = 1"),
        case(UnsupportedCollationLocale, "SELECT name FROM t ORDER BY name COLLATE 'xx'"),
        case(UnsupportedCollationLocale, "SELECT nosuch FROM nosuch ORDER BY 1 COLLATE 'de-u-ks-foo'"),
        case(UnsupportedCollationLocale, "INSERT INTO r SELECT name FROM t ORDER BY name COLLATE 'de_DE'"),
        case(UnsupportedCollationLocale, "SELECT row_number() OVER (ORDER BY name COLLATE 'root') FROM t"),
        case(UnsupportedCollationLocale, "SELECT name FROM t ORDER BY name COLLATE 'en-u-kr-hira-kana'"),
        case(UnsupportedCollationLocale, "SELECT name FROM t ORDER BY name COLLATE 'en-u-kr-latn-latn'"),
        case(UnsupportedCollationLocale, "SELECT name FROM t ORDER BY name COLLATE 'en-u-kr-others'"),
        case(BadCollation, "SELECT id FROM t ORDER BY id COLLATE 'de'"),
        case(BadCollation, "SELECT name FROM t ORDER BY [qty] DESC COLLATE 'de'"),
        case(BadCollation, "INSERT INTO r SELECT name FROM t ORDER BY CAST(name AS FixedString(1)) COLLATE 'de'"),

        case(BadCollation, "SELECT count() OVER (ORDER BY qty COLLATE 'sv') FROM t"),
        case(ExpectedAllOrDistinct, "SELECT 1 UNION SELECT 2"),
        case(ExpectedAllOrDistinct, "INSERT INTO r SELECT name FROM t UNION SELECT 'z'"),
        case(ExpectedAllOrDistinct, "ALTER TABLE t DELETE WHERE id IN (SELECT 1 UNION SELECT 2)"),
        case(TooDeepRecursion, "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n) SELECT count() FROM n"),
        case(
            TooDeepRecursion,
            "ALTER TABLE t UPDATE qty = (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x FROM n) SELECT max(x) FROM n) WHERE 1",
        ),
        case(InvalidLimitExpression, "SELECT * FROM t LIMIT 'x'"),
        case(InvalidLimitExpression, "SELECT id FROM t LIMIT qty"),
        case(InvalidLimitExpression, "SELECT id FROM t LIMIT 1.5"),
        case(InvalidLimitExpression, "ALTER TABLE t DELETE WHERE id IN (SELECT id FROM t LIMIT 1 OFFSET NULL)"),
        case(UnknownStorage, "CREATE TABLE x(a Int64) ENGINE = Nope"),

        case(UnknownIndexType, "CREATE INDEX i ON t(name) TYPE nope"),
        case(UnknownIndexType, "CREATE INDEX i ON t(qty) TYPE Text(3)"),

        case(UnknownSetting, "CREATE TABLE x SETTINGS a = 'b' AS SELECT 1 AS a"),
        case(UnknownSetting, "CREATE TABLE x(a Int64) ENGINE = ColumnStore SETTINGS index_step_bytes = 1"),
        case(UnknownSetting, "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS compress = 1"),
        case(
            UnknownSetting,
            "ALTER TABLE mem MODIFY SETTING max_rows_to_keep = 1",
        ),
        case(UnknownSetting, "SET max_threadz = 4"),
        case(UnknownSetting, "SELECT id FROM t SETTINGS Max_Workers = 1"),

        case(InvalidEngineArguments, "CREATE TABLE x(a Int64) ENGINE = ColumnStore(a) ORDER BY a"),
        case(SortingKeyNotSupportedByEngine, "CREATE TABLE x(a Int64) ENGINE = MemoryStore ORDER BY a"),

        case(SortingKeyElementNotAStoredColumn, "CREATE TABLE x(a Int64) ENGINE = ColumnStore ORDER BY a + 1"),
        case(
            SortingKeyElementNotAStoredColumn,
            "CREATE TABLE x(a Int64,  b Int64 ALIAS (a * 2)) ENGINE = ColumnStore ORDER BY (a, b)",
        ),
        case(SortingKeyElementNotAStoredColumn, "CREATE TABLE x ENGINE = ColumnStore ORDER BY tuple(1) AS SELECT 1 AS a"),
        case(DuplicateSortingKeyColumn, "CREATE TABLE x(a Int64,  b Int64) ENGINE = ColumnStore ORDER BY (a, b, a)"),
        case(DuplicateSortingKeyColumn, "CREATE TABLE x(a Int64) ENGINE = ColumnStore PRIMARY KEY (a, A)"),
        case(DuplicateSortingKeyColumn, "CREATE TABLE x ENGINE = ColumnStore ORDER BY (a,  a) AS SELECT 1 AS a"),
        case(
            PrimaryKeyNotPrefixOfSortingKey,
            "CREATE TABLE x(a Int64,  b Int64) ENGINE = ColumnStore ORDER BY (a, b) PRIMARY KEY b",
        ),
        case(
            PrimaryKeyNotPrefixOfSortingKey,
            "CREATE TABLE x ENGINE = ColumnStore ORDER BY a PRIMARY KEY (a,  b) AS SELECT 1 AS a, 2 AS b",
        ),
        case(TooManyParts, "INSERT INTO mc VALUES (2, 'b')"),
        case(TooManyParts, "INSERT INTO mc SELECT id, name FROM t"),
        case(TooManyPartitions, "INSERT INTO mcp VALUES (1, 1), (2, 2), (3, 3)"),
        case(
            TooManyPartitions,
            "INSERT INTO mcp SELECT number, number FROM numbers(3)",
        ),
        case(
            PartitioningNotSupportedByEngine,
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore PARTITION BY a",
        ),
        case(
            PartitioningNotSupportedByEngine,
            "ALTER TABLE mem DROP PARTITION 1",
        ),
        case(
            PartitioningNotSupportedByEngine,
            "OPTIMIZE TABLE mem PARTITION 1",
        ),
        case(UnknownPartition, "ALTER TABLE mcp ATTACH PARTITION 999"),
        case(UnknownPartition, "ALTER TABLE mcp ATTACH PART '999_1_1_0'"),
        case(
            UnknownPartition,
            "ALTER TABLE mcp MOVE PARTITION 999 TO DISK 'default'",
        ),
        case(AlterOfColumnIsForbidden, "ALTER TABLE mc DROP COLUMN k"),
        case(AlterOfColumnIsForbidden, "ALTER TABLE mc RENAME COLUMN k TO z"),
        case(AlterOfColumnIsForbidden, "ALTER TABLE mc MODIFY COLUMN k String"),
        case(CannotUpdateColumn, "ALTER TABLE mc UPDATE k = 5 WHERE 1"),
        case(CannotUpdateColumn, "ALTER TABLE mcg UPDATE f = 5 WHERE 1"),
        case(CannotUpdateColumn, "ALTER TABLE mck UPDATE a = 5 WHERE 1"),
        Case {
            code: Unfinished,
            sql: "ALTER TABLE mcfail DELETE WHERE CAST(v AS UInt8) > 1 SETTINGS wait_for_mutations = 2".to_string(),
            cleanup: "KILL MUTATION WHERE table_name = 'mcfail' AND is_complete = 0",
        },
        Case {
            code: Unfinished,
            sql: "ALTER TABLE mcfail UPDATE v = 'z' WHERE CAST(v AS UInt8) > 1 SETTINGS wait_for_mutations = 2".to_string(),
            cleanup: "KILL MUTATION WHERE table_name = 'mcfail' AND is_complete = 0",
        },
        case(MultipleAssignmentsToColumn, "ALTER TABLE mc UPDATE v = 'a', v = 'b' WHERE 1"),
        case(MultipleAssignmentsToColumn, "ALTER TABLE mem UPDATE k = 1, k = 2 WHERE 1"),
        case(NotFoundColumnInBlock, "ALTER TABLE mc DROP COLUMN nope"),
        case(NotFoundColumnInBlock, "ALTER TABLE mc RENAME COLUMN nope TO z"),
        case(NotFoundColumnInBlock, "ALTER TABLE mc MODIFY COLUMN nope Int64"),
        case(NotFoundColumnInBlock, "ALTER TABLE t RENAME COLUMN nope TO z"),
        case(NotFoundColumnInBlock, "ALTER TABLE t DROP COLUMN nope"),
        case(IncompleteInput, "ALTER TABLE mc DELETE"),
        case(IncompleteInput, "ALTER TABLE mc UPDATE v = 'x'"),
        case(IncompleteInput, "KILL MUTATION"),
        case(IncompleteInput, "KILL MUTATION WHERE"),

        case(ReadonlySetting, "ALTER TABLE mc MODIFY SETTING index_step = 64"),
        case(ReadonlySetting, "ALTER TABLE mc MODIFY SETTING part_limit = 5, index_step = 4096"),
        case(SettingConstraintViolation, "ALTER TABLE mem MODIFY SETTING min_rows = 20"),
        case(SettingConstraintViolation, "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS min_bytes = 1"),
        case(
            SettingConstraintViolation,
            "CREATE TABLE x ENGINE = MemoryStore SETTINGS min_rows = 2, max_rows = 1 AS SELECT 1 AS a",
        ),

        Case {
            code: MergesStopped,
            sql: "SYSTEM STOP MERGES mc; OPTIMIZE TABLE mc FINAL".into(),
            cleanup: "SYSTEM START MERGES mc",
        },
        Case {
            code: MergesStopped,
            sql: "SYSTEM STOP MERGES; OPTIMIZE TABLE default.mc".into(),
            cleanup: "SYSTEM START MERGES",
        },
        case(InvalidSettingValue, "CREATE TABLE x(a Int64) ENGINE = ColumnStore SETTINGS index_step = 0"),
        case(
            InvalidSettingValue,
            "CREATE TABLE x ENGINE = ColumnStore SETTINGS max_merge_parts = 1 AS SELECT 1 AS a",
        ),
        case(InvalidSettingValue, "ALTER TABLE mem MODIFY SETTING max_rows = -1"),
        case(InvalidSettingValue, "ALTER TABLE mc MODIFY SETTING part_limit = 'many'"),
        case(InvalidSettingValue, "SET max_workers = -1"),
        case(InvalidSettingValue, "SET max_workers = 2, merge_min_rows_per_task = 0"),
        case(InvalidSettingValue, "SELECT id FROM t SETTINGS max_query_memory = 'x'"),
        case(CannotConvertType, "ALTER TABLE t UPDATE name = NULL WHERE 1"),
        case(CannotConvertType, "SELECT CAST(NULL AS Int8)"),
        case(CannotConvertType, "SELECT CAST([1] AS Int8)"),
        case(CannotParseText, "INSERT INTO t(id, name) VALUES ('x', 'q')"),
        case(CannotParseText, "SELECT CAST('x' AS Int8)"),
        case(CannotParseText, "ALTER TABLE t UPDATE id = 'x' WHERE id = 1"),
        case(UnknownElementOfEnum, "SELECT CAST('z' AS Enum8('a' = 1))"),
        case(UnknownElementOfEnum, "SELECT CAST(5 AS Enum8('a' = 1))"),
        case(DecimalOverflow, "SELECT to_decimal32(1, 2) * to_decimal32(100000000, 0)"),
        case(DecimalOverflow, "SELECT CAST(1e20 AS Decimal(9, 0))"),
        case(TooLargeStringSize, "SELECT CAST('abc' AS FixedString(2))"),
        case(TooLargeStringSize, "ALTER TABLE t UPDATE name = CAST(name || 'xyz' AS FixedString(2)) WHERE 1"),
        case(IllegalDivision, "SELECT 1 % 0"),
        case(IllegalDivision, "ALTER TABLE t UPDATE qty = qty % 0 WHERE 1"),
        case(SizesOfArraysDontMatch, "INSERT INTO nest VALUES (2, [1, 2], ['x'])"),
        case(SizesOfArraysDontMatch, "ALTER TABLE nest UPDATE n.a = [1, 2] WHERE 1"),
        case(SizesOfArraysDontMatch, "SELECT nested(['a', 'b'], [1], [1, 2])"),
        case(SizesOfArraysDontMatch, "SELECT CAST([1, 2] AS QBit(Float32, 3))"),

        case(CheckViolation, "INSERT INTO t VALUES (3, 'c', -1)"),

        case(FormatError, "SELECT CAST(hex_decode('05') AS AggregateFunction(sum, UInt64))"),
        case(FormatError, "INSERT INTO st VALUES (2, hex_decode('05'))"),
        case(FormatError, "ALTER TABLE st UPDATE s = hex_decode('0500') WHERE 1"),
        case(QueryMemoryLimitExceeded, "SELECT id, name FROM t ORDER BY name SETTINGS max_query_memory = 1"),
        case(QueryMemoryLimitExceeded, "SELECT name, count() FROM t GROUP BY name SETTINGS max_query_memory = 1"),
        case(QueryMemoryLimitExceeded, "SELECT DISTINCT qty FROM t SETTINGS max_query_memory = 1"),
        case(QueryMemoryLimitExceeded, "SELECT x.id FROM t AS x JOIN t AS y ON x.qty = y.qty SETTINGS max_query_memory = 1"),

        Case {
            code: QueryMemoryLimitExceeded,
            sql: "SET max_query_memory = 1; ALTER TABLE t UPDATE qty = qty WHERE id IN (SELECT id FROM t GROUP BY id)".into(),
            cleanup: "SET max_query_memory = 0",
        },
        Case {
            code: QueryMemoryLimitExceeded,
            sql: "SET max_query_memory = 1; INSERT INTO r SELECT name FROM t ORDER BY name".into(),
            cleanup: "SET max_query_memory = 0",
        },
        Case {
            code: TriggerRecursionLimit,
            sql: "CREATE TABLE _trig_self(id Int64) ENGINE = MemoryStore; CREATE TRIGGER _t_self AFTER INSERT ON _trig_self FOR EACH ROW EXECUTE INSERT INTO _trig_self VALUES (NEW.id + 1); INSERT INTO _trig_self VALUES (1)".into(),
            cleanup: "DROP TABLE IF EXISTS _trig_self",
        },
        Case {
            code: TriggerRecursionLimit,
            sql: "CREATE TABLE _trig_a(id Int64) ENGINE = MemoryStore; CREATE TABLE _trig_b(id Int64) ENGINE = MemoryStore; CREATE TRIGGER _t_ab AFTER INSERT ON _trig_a FOR EACH ROW EXECUTE INSERT INTO _trig_b VALUES (NEW.id + 1); CREATE TRIGGER _t_ba AFTER INSERT ON _trig_b FOR EACH ROW EXECUTE INSERT INTO _trig_a VALUES (NEW.id + 1); INSERT INTO _trig_a VALUES (1)".into(),
            cleanup: "DROP TABLE IF EXISTS _trig_a; DROP TABLE IF EXISTS _trig_b",
        },
        Case {
            code: ProcedureRecursionLimit,
            sql: "CREATE PROCEDURE _proc_inf(n Int64) AS BEGIN CALL _proc_inf(n + 1); END; CALL _proc_inf(1)".into(),
            cleanup: "DROP PROCEDURE IF EXISTS _proc_inf",
        },
        Case {
            code: ProcedureRecursionLimit,
            sql: "CREATE PROCEDURE _proc_a(n Int64) AS BEGIN CALL _proc_b(n + 1); END; CREATE PROCEDURE _proc_b(n Int64) AS BEGIN CALL _proc_a(n + 1); END; CALL _proc_a(1)".into(),
            cleanup: "DROP PROCEDURE IF EXISTS _proc_a; DROP PROCEDURE IF EXISTS _proc_b",
        },
        Case {
            code: ProcedureException,
            sql: "DO $$ BEGIN RAISE EXCEPTION 'boom'; END $$".into(),
            cleanup: "",
        },
        Case {
            code: ProcedureException,
            sql: "CREATE PROCEDURE _proc_boom(x Int64) AS BEGIN RAISE EXCEPTION 'boom: %', x; END; CALL _proc_boom(1)".into(),
            cleanup: "DROP PROCEDURE IF EXISTS _proc_boom",
        },
        Case {
            code: NoDataFound,
            sql: "DO $$ DECLARE v Int64 = 0; BEGIN SELECT id INTO STRICT v FROM t WHERE 1 = 0; END $$".into(),
            cleanup: "",
        },
        Case {
            code: NoDataFound,
            sql: "CREATE PROCEDURE _proc_ndf() AS BEGIN DECLARE v String = ''; SELECT name INTO STRICT v FROM t WHERE id = 999; END; CALL _proc_ndf()".into(),
            cleanup: "DROP PROCEDURE IF EXISTS _proc_ndf",
        },
        Case {
            code: TooManyRows,
            sql: "DO $$ DECLARE v Int64 = 0; BEGIN SELECT number INTO STRICT v FROM numbers(2); END $$".into(),
            cleanup: "",
        },
        Case {
            code: TooManyRows,
            sql: "CREATE PROCEDURE _proc_tmr() AS BEGIN DECLARE v Int64 = 0; SELECT id INTO STRICT v FROM t; END; CALL _proc_tmr()".into(),
            cleanup: "DROP PROCEDURE IF EXISTS _proc_tmr",
        },
        case(UserAlreadyExists, "CREATE USER _rbac_u1 WITH PASSWORD 'pw'"),
        case(UserAlreadyExists, "ALTER USER _rbac_u1 RENAME TO default"),
        case(UnknownUser, "DROP USER _rbac_missing"),
        case(UnknownUser, "SHOW CREATE USER _rbac_missing"),
        case(RoleAlreadyExists, "CREATE ROLE _rbac_r1"),
        case(RoleAlreadyExists, "ALTER ROLE _rbac_r1 RENAME TO _rbac_r2"),
        case(UnknownRole, "DROP ROLE _rbac_missing_role"),
        case(UnknownRole, "SET ROLE _rbac_missing_role"),
        case(RoleCycle, "GRANT _rbac_r1 TO _rbac_r1"),
        case(RoleCycle, "GRANT _rbac_r2 TO _rbac_r1"),
        case(InvalidAccessOperation, "CREATE USER _rbac_bad WITH PASSWORD ''"),
        case(InvalidAccessOperation, "CREATE USER _rbac_bad WITH PASSWORD HASH 'not-a-valid-hash'"),
        case(InvalidAccessOperation, "GRANT SYSTEM ON default.t TO _rbac_u1"),
        case(RowPolicyAlreadyExists, "CREATE ROW POLICY _rbac_rp1 ON t USING (id > 0) TO _rbac_u1"),
        case(RowPolicyAlreadyExists, "ALTER ROW POLICY _rbac_rp2 ON t RENAME TO _rbac_rp1"),
        case(UnknownRowPolicy, "DROP ROW POLICY _rbac_rp_missing ON t"),
        case(UnknownRowPolicy, "SHOW CREATE ROW POLICY _rbac_rp_missing ON t"),
        case(SettingsProfileAlreadyExists, "CREATE SETTINGS PROFILE _rbac_sp1 SETTINGS max_workers = 1"),
        case(SettingsProfileAlreadyExists, "ALTER SETTINGS PROFILE _rbac_sp2 RENAME TO _rbac_sp1"),
        case(UnknownSettingsProfile, "DROP SETTINGS PROFILE _rbac_sp_missing"),
        case(UnknownSettingsProfile, "SHOW CREATE SETTINGS PROFILE _rbac_sp_missing"),
        case(SettingsProfileCycle, "ALTER SETTINGS PROFILE _rbac_sp1 INHERIT _rbac_sp1"),
        case(SettingsProfileCycle, "ALTER SETTINGS PROFILE _rbac_sp1 INHERIT _rbac_sp2"),
        case(QuotaAlreadyExists, "CREATE QUOTA _rbac_q1 FOR INTERVAL 1 MINUTE MAX queries = 5"),
        case(QuotaAlreadyExists, "ALTER QUOTA _rbac_q2 RENAME TO _rbac_q1"),
        case(UnknownQuota, "DROP QUOTA _rbac_q_missing"),
        case(UnknownQuota, "SHOW CREATE QUOTA _rbac_q_missing"),
        case(ReadRowsLimitExceeded, "SELECT id FROM t SETTINGS max_read_rows = 1"),
        case(ReadRowsLimitExceeded, "SELECT x FROM r SETTINGS max_read_rows = 1"),
        case(ResultRowsLimitExceeded, "SELECT id FROM t SETTINGS max_result_rows = 1"),
        case(ResultRowsLimitExceeded, "SELECT number FROM numbers(5) SETTINGS max_result_rows = 2"),
    ]
}

struct Bare;

struct Keyed;

struct TextIndex;

struct Empty(TableDef);

struct NoRows;

impl ScanCursor for NoRows {
    fn next_row(&mut self) -> coordinator::Result<Option<coordinator_types::Row>> {
        Ok(None)
    }
}

impl StorageTable for Empty {
    fn def(&self) -> &TableDef {
        &self.0
    }

    fn scan<'a>(
        &'a self,
        _: ReadCtx<'a>,
        _: &ScanRequest,
    ) -> coordinator::Result<Box<dyn ScanCursor + 'a>> {
        Ok(Box::new(NoRows))
    }

    fn append(&self, _: ReadCtx<'_>, _: coordinator_types::Row) -> coordinator::Result<()> {
        Ok(())
    }
}

fn stub_stores(ty: &DataType) -> bool {
    !matches!(ty.base(), DataType::Array(_))
}

impl StorageEngine for Bare {
    fn name(&self) -> &'static str {
        "Bare"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::from(Capability::Persistence)
    }

    fn stores_type(&self, ty: &DataType) -> bool {
        stub_stores(ty)
    }

    fn validate(
        &self,
        table: &TableDef,
        clause: Option<&StorageClause>,
    ) -> coordinator::Result<()> {
        let Some(clause) = clause else { return Ok(()) };
        no_arguments(self.name(), table, clause)?;
        for setting in &clause.settings {
            if setting.name != "max_rows" {
                return Err(unknown_setting(self.name(), table, setting));
            }
            if !matches!(&setting.value, Literal::Number(n) if matches!(n.value, NumberValue::UInt64(_)))
            {
                return Err(invalid_setting_value(
                    self.name(),
                    table,
                    setting,
                    "a count",
                ));
            }
        }
        Ok(())
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> coordinator::Result<Box<dyn StorageTable>> {
        Ok(Box::new(Empty(table.clone())))
    }
}

impl StorageEngine for Keyed {
    fn name(&self) -> &'static str {
        "Keyed"
    }

    fn capabilities(&self) -> Capabilities {
        Capability::Persistence | Capability::AlterColumns
    }

    fn stores_type(&self, ty: &DataType) -> bool {
        stub_stores(ty)
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> coordinator::Result<Box<dyn StorageTable>> {
        Ok(Box::new(Empty(table.clone())))
    }
}

impl IndexKind for TextIndex {
    fn name(&self) -> &'static str {
        "Text"
    }

    fn requires(&self) -> Capability {
        Capability::TextIndex
    }

    fn validate(&self, _: &TableDef, _: &CreateIndex) -> coordinator::Result<()> {
        Ok(())
    }
}

fn stub_registry() -> Arc<EngineRegistry> {
    let mut registry = builtin_registry();
    registry.register(Arc::new(Bare)).unwrap();
    registry.register(Arc::new(Keyed)).unwrap();
    registry.register_index_kind(Arc::new(TextIndex)).unwrap();
    Arc::new(registry)
}

const ENGINE_FIXTURE: &str = "
    CREATE TABLE bt(id Int64,  name String) ENGINE = MemoryStore;
    CREATE TABLE log(a Int64, b String) ENGINE = Bare;
    CREATE TABLE keyed(id Int64) ENGINE = Keyed;

";

fn engine_cases() -> Vec<Case> {
    use ErrorCode::*;
    vec![
        case(
            UpdateDeleteNotSupportedByEngine,
            "DELETE FROM log WHERE a = 1",
        ),
        case(
            UpdateDeleteNotSupportedByEngine,
            "UPDATE log SET b = 'x' WHERE a = 1",
        ),
        case(
            SortingKeyNotSupportedByEngine,
            "CREATE TABLE x(a Int64) ENGINE = Bare ORDER BY a",
        ),
        case(
            SortingKeyNotSupportedByEngine,
            "CREATE TABLE x(a Int64) ENGINE = Bare PRIMARY KEY a",
        ),
        case(
            AlterSettingsNotSupportedByEngine,
            "ALTER TABLE log MODIFY SETTING max_rows = 1",
        ),
        case(
            AlterSettingsNotSupportedByEngine,
            "ALTER TABLE keyed MODIFY SETTING max_rows = 1",
        ),
        case(
            InvalidSettingValue,
            "CREATE TABLE x(a Int64) ENGINE = Bare SETTINGS max_rows = 'many'",
        ),
        case(
            InvalidSettingValue,
            "CREATE TABLE x ENGINE = Bare SETTINGS max_rows = -1 AS SELECT 1 AS a",
        ),
        case(
            TextIndexNotSupportedByEngine,
            "CREATE INDEX i ON bt(name) TYPE Text",
        ),
        case(
            TextIndexNotSupportedByEngine,
            "CREATE INDEX i ON keyed(id) TYPE Text(2)",
        ),
        case(
            ColumnTypeNotSupportedByEngine,
            "CREATE TABLE x(a Int64,  b Array(Int64)) ENGINE = Bare",
        ),
        case(
            ColumnTypeNotSupportedByEngine,
            "ALTER TABLE keyed ADD COLUMN tags Array(String)",
        ),
        case(UnsupportedFeature, "ALTER TABLE log ADD COLUMN c Int64"),
        case(UnsupportedFeature, "ALTER TABLE log RENAME COLUMN a TO z"),
        case(UnsupportedFeature, "ALTER TABLE log DROP COLUMN b"),
    ]
}

#[test]
fn every_engine_code_is_raised_where_the_engine_refuses() {
    let mut db = coordinator_engine::open_in_memory_with(stub_registry())
        .expect("open with the stub engines");
    db.execute(ENGINE_FIXTURE).expect("engine fixture");
    let schema = "SELECT object_name, engine_name, create_statement FROM system.table_catalog WHERE database_name = 'default' ORDER BY object_name";
    let before = format!("{:?}", db.query(schema).expect("schema").rows);

    let mut failures = Vec::new();
    for case in engine_cases() {
        match db.query(&case.sql) {
            Ok(_) => failures.push(format!("{}: succeeded\n    sql: {}", case.code, case.sql)),
            Err(e) if e.error_code() != case.code => {
                failures.push(format!("{}: got {e}\n    sql: {}", case.code, case.sql));
            }
            Err(_) => {}
        }
    }
    assert!(
        failures.is_empty(),
        "wrong codes:\n  {}",
        failures.join("\n  ")
    );
    assert_eq!(
        format!("{:?}", db.query(schema).expect("schema").rows),
        before,
        "a failed statement changed the schema"
    );
}

#[test]
fn a_capability_refusal_names_the_engine_and_the_table() {
    let mut db =
        coordinator_engine::open_in_memory_with(stub_registry()).expect("open stub engines");
    db.execute(ENGINE_FIXTURE).expect("engine fixture");
    for sql in [
        "ALTER TABLE log ADD COLUMN c Int64",
        "ALTER TABLE log DELETE WHERE a = 1",
    ] {
        let err = db.execute(sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
        assert!(err.message().contains("Bare"), "{err}");
        if sql == "ALTER TABLE log ADD COLUMN c Int64" {
            assert!(err.message().contains("log"), "{err}");
        }
    }
    let err = db
        .execute("CREATE TABLE x(a Array(Int64)) ENGINE = Bare")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ColumnTypeNotSupportedByEngine);
    assert!(err.message().contains("Bare"));
    assert!(err.message().contains("x.a"));
}

const NOT_REACHABLE_FROM_SQL: &[(ErrorCode, &str)] = &[
    (
        ErrorCode::SqlError,
        "fallback only; `seams.rs` forbids raising it",
    ),
    (ErrorCode::IoError, "`io_error_*` below: an unusable path"),
    (
        ErrorCode::ConstraintViolation,
        "fallback only; every constraint has its own code",
    ),
    (
        ErrorCode::UnknownError,
        "`report_maps_foreign_io_and_other_errors` in `coordinator-types`",
    ),
    (
        ErrorCode::ProtocolError,
        "`server_refuses_sessions_without_a_matching_hello` in `coordinator-cli`",
    ),
    (
        ErrorCode::ConfigurationError,
        "`query_option_runs_sql_once_and_reports_errors_by_exit_code` in `coordinator-cli`",
    ),
    (
        ErrorCode::ResponseTooLarge,
        "`oversized_responses_are_response_too_large` in `coordinator-cli`",
    ),
    (
        ErrorCode::InternalError,
        "engine unit tests; an engine bug, never a user error",
    ),
    (
        ErrorCode::RequestTooLarge,
        "`oversized_sql_is_request_too_large_and_not_sent` in `coordinator-cli`",
    ),
    (
        ErrorCode::AuthenticationRequired,
        "`http_routes_require_basic_credentials_when_users_exist` in `coordinator-cli`",
    ),
    (
        ErrorCode::AuthenticationFailed,
        "`http_routes_require_basic_credentials_when_users_exist` in `coordinator-cli`",
    ),
    (
        ErrorCode::UnknownNode,
        "`metastore_dynamic_node_add_and_remove` in `coordinator-metastore`: cluster management command referencing an unknown node",
    ),
    (
        ErrorCode::NodeAlreadyExists,
        "`metastore_dynamic_node_add_and_remove` in `coordinator-metastore`: cluster management command adding a duplicate node",
    ),
    (
        ErrorCode::NoMetastoreQuorum,
        "`metastore_quorum_loss_reports_no_quorum` in `coordinator-metastore`: Raft metastore without an active quorum",
    ),
    (
        ErrorCode::NotMetastoreLeader,
        "`metastore_client_write_forwards_or_reports_not_leader` in `coordinator-metastore`: write submitted to a non-leader node",
    ),
    (
        ErrorCode::ShardFailoverInProgress,
        "`metastore_failover_rejects_when_no_replica_or_stale_epoch` in `coordinator-metastore`: shard failover conflict or missing replica",
    ),
    (
        ErrorCode::DistributedTxOutcomeUnknown,
        "`distributed_tx_reports_outcome_unknown_when_phase2_quorum_is_lost` in `coordinator-cluster`: distributed 2PC Phase-2 decision lost quorum",
    ),
    (
        ErrorCode::ServerMemoryLimitExceeded,
        "`server_memory_limit_is_distinct_from_the_query_limit` in `coordinator-cli`: process-wide memory configuration",
    ),
    (
        ErrorCode::TooManyQueries,
        "`concurrent_query_limit_refuses_new_work_and_releases_its_permit` in `coordinator-cli`: server admission",
    ),
    (
        ErrorCode::TooManyConnections,
        "`connection_limit_refuses_a_second_session_until_the_first_closes` in `coordinator-cli`: server admission",
    ),
    (
        ErrorCode::QueryWasCancelled,
        "`processes_cancel_running_queries_with_the_dedicated_error_code` in `system_tables`: cancellation through the public query API",
    ),
    (
        ErrorCode::TimeoutExceeded,
        "`a_query_deadline_stops_long_execution_and_resets_for_the_next_statement` in `external_execution`: query deadlines",
    ),
    (
        ErrorCode::ChecksumDoesntMatch,
        "`every_flipped_byte_is_caught_by_the_checksum` in `coordinator-blocks`: a corrupt data file of a table engine",
    ),
    (
        ErrorCode::CannotDecompress,
        "`wrong_recorded_size_cannot_be_decompressed` in `coordinator-blocks`: a corrupt data file of a table engine",
    ),
    (
        ErrorCode::TooManyUnexpectedDataParts,
        "`too_many_broken_parts_refuse_the_table_until_a_setting_lets_it_load` in `columnstore_files`: damaged files of a table",
    ),
    (
        ErrorCode::ConcurrentDdl,
        "`an_insert_started_before_column_rename_refuses_stale_publication` in `columnstore_transactions`: concurrent DDL during a streaming INSERT",
    ),
    (
        ErrorCode::TransactionConflict,
        "`columnstore_same_row_conflict_and_disjoint_rebase` and `memory_conflict_and_fk_write_skew` in `transactions`: concurrent multi-connection commit conflicts",
    ),
    (
        ErrorCode::DatabaseInUse,
        "`database_in_use_when_another_process_has_it_open` below: a second process",
    ),
    (
        ErrorCode::ObjectStorageError,
        "`missing_remote_blob_reports_object_storage_error` in `coordinator-object-store`: remote S3/R2 operation failure",
    ),
    (
        ErrorCode::ObjectStorageReadOnly,
        "`read_only_object_disk_refuses_mutations` in `coordinator-object-store`: write targeted at a read-only object disk",
    ),
    (
        ErrorCode::AsyncInsertQueueFull,
        "`async_insert_queue_full_and_timeout` in `async_insert`: queue memory limit exceeded for non-waiting async insert",
    ),
    (
        ErrorCode::AsyncInsertTimeout,
        "`async_insert_queue_full_and_timeout` in `async_insert`: waiting async insert exceeded wait_for_async_insert_timeout",
    ),
    (
        ErrorCode::BackupAlreadyExists,
        "`backup_error_codes_requiring_allowed_path` below: requires configured <backups><allowed_path>",
    ),
    (
        ErrorCode::BackupTableNotEmpty,
        "`backup_error_codes_requiring_allowed_path` below: requires configured <backups><allowed_path>",
    ),
    (
        ErrorCode::BackupSchemaMismatch,
        "`backup_error_codes_requiring_allowed_path` below: requires configured <backups><allowed_path>",
    ),
    (
        ErrorCode::BackupCorrupted,
        "`backup_error_codes_requiring_allowed_path` below: requires configured <backups><allowed_path>",
    ),
    (
        ErrorCode::BackupWasCancelled,
        "`backup_error_codes_cancellation_and_concurrency_limit` below: requires throttled async backup + KILL BACKUP",
    ),
    (
        ErrorCode::TooManyBackups,
        "`backup_error_codes_cancellation_and_concurrency_limit` below: requires <backups><max_concurrent_jobs> saturation",
    ),
    (
        ErrorCode::AccountDisabled,
        "`rbac_error_codes_disabled` below: requires authenticating or querying as a disabled/expired user",
    ),
    (
        ErrorCode::SearchSnapshotExpired,
        "`lease_registry_expires_and_evicts_snapshots` in `coordinator-storage`: server-side pinned search snapshot lease expired or evicted before Phase-2 locator fetch",
    ),
    (
        ErrorCode::RowPolicyViolation,
        "`rbac_wave2_error_codes` below: requires a non-admin session inserting/updating a row that fails a ROW POLICY WITH CHECK predicate",
    ),
    (
        ErrorCode::QuotaExceeded,
        "`rbac_wave2_error_codes` below: requires a non-admin session exhausting an active QUOTA interval limit",
    ),
    (
        ErrorCode::TooManyConcurrentQueries,
        "`rbac_wave2_error_codes` below: requires two concurrent non-admin sessions exceeding max_concurrent_queries",
    ),
    (
        ErrorCode::IncompatibleFormatVersion,
        "`rolling_upgrade_error_codes` below and `upgrade_compat`: on-disk container/part format version outside supported compatibility window",
    ),
    (
        ErrorCode::IncompatibleProtocolVersion,
        "`rolling_upgrade_error_codes` below and `coordinator-cli::protocol::tests`: native TCP client/server HELLO protocol version ranges do not overlap",
    ),
    (
        ErrorCode::ClusterUpgradeBlocked,
        "`rolling_upgrade_error_codes` below and `coordinator-metastore::tests`: SYSTEM UPGRADE CLUSTER FINALIZE blocked while nodes lag target version",
    ),
];

fn snapshot(db: &mut Connection) -> Vec<String> {
    let mut out = Vec::new();
    for sql in FIXTURE_ROWS {
        let rows = db
            .query(sql)
            .unwrap_or_else(|e| panic!("snapshot `{sql}` failed: {e}"));
        out.push(format!("{sql}: {:?}", rows.rows));
    }
    let schema = db.query("SELECT object_name, engine_name, create_statement FROM system.table_catalog WHERE database_name = 'default' ORDER BY object_name");
    out.push(format!(
        "schema: {:?}",
        schema.expect("schema snapshot").rows
    ));
    out
}

#[test]
fn every_sql_reachable_code_is_raised_where_its_cause_is_detected() {
    let mut db = Connection::open_in_memory().expect("open in-memory database");
    db.execute(FIXTURE).expect("fixture");
    db.set_select_access(Arc::new(ExceptSecret));
    let before = snapshot(&mut db);

    let mut failures = Vec::new();
    for case in cases() {
        match db.query(&case.sql) {
            Ok(_) => failures.push(format!("{}: succeeded\n    sql: {}", case.code, case.sql)),
            Err(e) if e.error_code() != case.code => {
                failures.push(format!("{}: got {e}\n    sql: {}", case.code, case.sql));
            }
            Err(_) => {}
        }
        if !case.cleanup.is_empty() {
            db.execute(case.cleanup)
                .unwrap_or_else(|e| panic!("cleanup `{}`: {e}", case.cleanup));
        }
    }
    assert!(
        failures.is_empty(),
        "wrong codes:\n  {}",
        failures.join("\n  ")
    );

    assert_eq!(
        snapshot(&mut db),
        before,
        "a failed statement changed the database"
    );
    db.execute("INSERT INTO t VALUES (3, 'c', 3); ALTER TABLE t DELETE WHERE id = 3")
        .expect("the connection still writes after the failures");
}

#[test]
fn every_code_is_covered_by_sql_or_listed_as_unreachable() {
    let mut per_code = std::collections::BTreeMap::<ErrorCode, usize>::new();
    for case in cases().into_iter().chain(engine_cases()) {
        *per_code.entry(case.code).or_default() += 1;
    }
    let unreachable: BTreeSet<ErrorCode> = NOT_REACHABLE_FROM_SQL.iter().map(|(c, _)| *c).collect();
    for &code in ErrorCode::ALL {
        let count = per_code.get(&code).copied().unwrap_or(0);
        if unreachable.contains(&code) {
            assert_eq!(
                count, 0,
                "{code} is listed as unreachable but has SQL cases"
            );
        } else {
            assert!(
                count >= 2,
                "{code} needs at least two SQL cases, has {count}"
            );
        }
    }
}

#[test]
fn display_is_the_permanent_one_line_format() {
    let err = Error::new(ErrorCode::UnknownTable, "Unknown table users");
    assert_eq!(
        err.to_string(),
        "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table users"
    );
    assert_eq!((err.code(), err.name()), (1002, "UNKNOWN_TABLE"));
    assert_eq!(err.category(), ErrorCategory::Sql);
    assert_eq!(err.message(), "Unknown table users");
}

#[test]
fn one_cause_has_one_code_whatever_the_wording() {
    let mut db = Connection::open_in_memory().expect("open in-memory database");
    let statements = [
        "SELECT * FROM aux.t",
        "INSERT INTO aux.t VALUES (1)",
        "ALTER TABLE aux.t DELETE WHERE 1",
        "ALTER TABLE aux.t UPDATE a = 1 WHERE 1",
    ];
    for sql in statements {
        let err = db.execute(sql).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownDatabase, "{sql}: {err}");
        assert!(err.message().contains("aux"), "{sql}: {err}");
    }
}

struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new() -> TempDb {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_error_codes_{}_{n}_{nanos}.db",
            std::process::id()
        ));
        TempDb { path }
    }

    fn open(&self) -> Connection {
        Connection::open(&self.path).unwrap_or_else(|e| panic!("open {:?}: {e}", self.path))
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
        let _ = std::fs::remove_file(&self.path);
    }
}

fn open_error(path: &Path) -> Error {
    match Connection::open(path) {
        Ok(_) => panic!("opening {path:?} succeeded"),
        Err(e) => e,
    }
}

#[test]
fn format_error_for_a_path_that_is_not_a_database_directory() {
    let tmp = TempDb::new();
    std::fs::write(&tmp.path, b"unrelated file").expect("write regular file");
    let err = open_error(&tmp.path);
    assert_eq!(err.error_code(), ErrorCode::FormatError, "{err}");
}

#[test]
fn io_error_for_an_unusable_parent_directory() {
    let tmp = TempDb::new();
    std::fs::write(&tmp.path, b"regular file").expect("write parent file");
    let err = open_error(&tmp.path.join("child"));
    assert_eq!(err.error_code(), ErrorCode::IoError, "{err}");
}

const CHILD_DATABASE: &str = "COORDINATOR_ERROR_CODES_CHILD_DATABASE";

#[test]
fn database_in_use_when_another_process_has_it_open() {
    let tmp = TempDb::new();
    let mut held = tmp.open();
    held.execute("CREATE TABLE t(a Int64)")
        .expect("create the table");
    let child = |db: &Path| {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "database_in_use_child",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_DATABASE, db)
            .output()
            .expect("run the child");
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    let canonical = tmp.path.canonicalize().unwrap();
    let expected = format!(
        "child: CoordinatorDB::Exception [code=3002 name=DATABASE_IN_USE]: database is in use by another process: {}",
        canonical.display()
    );

    let stderr = child(&tmp.path);
    assert_eq!(
        stderr.lines().filter(|l| *l == expected).count(),
        1,
        "child output:\n{stderr}"
    );

    tmp.open()
        .query("SELECT count(*) FROM t")
        .expect("the same process opens it again");
    drop(held);
    let stderr = child(&tmp.path);
    assert!(
        stderr.lines().any(|l| l == "child: opened"),
        "child output:\n{stderr}"
    );
}

#[test]
#[ignore = "run by database_in_use_when_another_process_has_it_open in a child process"]
fn database_in_use_child() {
    let Some(path) = std::env::var_os(CHILD_DATABASE) else {
        return;
    };
    match Connection::open(Path::new(&path)) {
        Ok(_) => eprintln!("child: opened"),
        Err(e) => eprintln!("child: {e}"),
    }
}

#[test]
fn unknown_storage_when_a_table_names_an_unregistered_engine() {
    let tmp = TempDb::new();
    {
        let mut db = coordinator_engine::open_with(&tmp.path, stub_registry())
            .expect("open with the stub engines");
        db.execute("CREATE TABLE bt(a Int64); CREATE TABLE log(a Int64) ENGINE = Bare")
            .expect("create the tables");
    }
    let err = open_error(&tmp.path);
    assert_eq!(
        (err.error_code(), err.message()),
        (ErrorCode::UnknownStorage, "unknown table engine: Bare")
    );
    let mut db = coordinator_engine::open_with(&tmp.path, stub_registry())
        .expect("reopen with the stub engines");
    let rows = db
        .query("SELECT object_name, engine_name FROM system.table_catalog WHERE database_name = 'default' ORDER BY object_name")
        .expect("schema")
        .rows;
    assert_eq!(
        format!("{rows:?}"),
        format!(
            "{:?}",
            [
                [Value::string("bt"), Value::string("ColumnStore")],
                [Value::string("log"), Value::string("Bare")]
            ]
        )
    );
}

fn errors_doc() -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operations/error-codes.mdx");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path:?}: {e}"))
}

fn doc_rows(doc: &str) -> BTreeSet<(u16, String, String)> {
    const SECTIONS: &[(&str, &str)] = &[
        ("## SQL Errors (`1000`–`1999`)", "SQL"),
        (
            "## Format and Storage Corruption Errors (`2000`–`2999`)",
            "Format",
        ),
        ("## I/O Errors (`3000`–`3999`)", "I/O"),
        ("## Constraint Violations (`4000`–`4999`)", "Constraint"),
        (
            "## Server, Protocol, Auth, and Consensus Errors (`5000`–`5999`)",
            "Server",
        ),
        ("## Resource Limit Errors (`6000`–`6999`)", "Resource limit"),
    ];
    let mut rows = BTreeSet::new();
    for &(heading, category) in SECTIONS {
        let start = doc
            .find(heading)
            .unwrap_or_else(|| panic!("docs/operations/error-codes.mdx has no {heading:?}"));
        let section = &doc[start + heading.len()..];
        let section = &section[..section.find("\n## ").unwrap_or(section.len())];
        for line in section.lines() {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            let Some(number) = cells
                .get(1)
                .and_then(|s| s.trim_matches('`').parse::<u16>().ok())
            else {
                continue;
            };
            let Some(name) = cells.get(2).map(|s| s.trim_matches('`').to_owned()) else {
                continue;
            };
            rows.insert((number, name, category.to_owned()));
        }
    }
    rows
}

#[test]
fn docs_list_exactly_the_registry() {
    let doc = errors_doc();
    let category = |code: ErrorCode| match code.category() {
        ErrorCategory::Sql => "SQL",
        ErrorCategory::Format => "Format",
        ErrorCategory::Io => "I/O",
        ErrorCategory::Constraint => "Constraint",
        ErrorCategory::Server => "Server",
        ErrorCategory::ResourceLimit => "Resource limit",
        _ => unreachable!("a category the documentation does not know"),
    };
    let registry: BTreeSet<_> = ErrorCode::ALL
        .iter()
        .map(|&code| {
            (
                code.number(),
                code.name().to_owned(),
                category(code).to_owned(),
            )
        })
        .collect();
    assert_eq!(
        doc_rows(&doc),
        registry,
        "docs/operations/error-codes.mdx registry tables"
    );
}

#[test]
fn backup_error_codes_requiring_allowed_path() {
    let tmp = TempDb::new();
    let db_dir = tmp.path.join("db");
    let backup_root = tmp.path.join("backups");
    std::fs::create_dir_all(&backup_root).expect("create backup root");

    let cfg = coordinator::EngineConfig {
        backups: coordinator::BackupsConfig {
            allowed_paths: vec![backup_root.clone()],
            ..coordinator::BackupsConfig::default()
        },
        ..coordinator::EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&db_dir, cfg).expect("open db with backup root");
    db.execute(
        "CREATE TABLE items(id Int64, name String) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');
         CREATE TABLE incompatible(id Int64, score Float64) ENGINE = ColumnStore ORDER BY id;",
    )
    .expect("seed backup tables");

    let bkp_dir = backup_root.join("bkp1");
    let bkp_path = bkp_dir.to_string_lossy().replace('\'', "''");
    db.execute(&format!("BACKUP TABLE items TO File('{bkp_path}')"))
        .expect("initial backup succeeds");

    // 1131 BACKUP_ALREADY_EXISTS: writing a second backup into the same destination.
    let err = db
        .execute(&format!("BACKUP TABLE items TO File('{bkp_path}')"))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupAlreadyExists, "{err}");

    // 1133 BACKUP_TABLE_NOT_EMPTY: restoring in default mode='create' over a non-empty table.
    let err = db
        .execute(&format!("RESTORE TABLE items FROM File('{bkp_path}')"))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupTableNotEmpty, "{err}");

    // 1135 BACKUP_SCHEMA_MISMATCH: appending into an existing table with an incompatible schema.
    let err = db
        .execute(&format!(
            "RESTORE TABLE items AS incompatible FROM File('{bkp_path}') SETTINGS mode = 'append'"
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupSchemaMismatch, "{err}");

    // 2004 BACKUP_CORRUPTED: corrupting backup.json and attempting to restore.
    let bad_dir = backup_root.join("corrupt");
    std::fs::create_dir_all(&bad_dir).expect("create corrupt dir");
    std::fs::write(bad_dir.join("backup.json"), b"{not valid json")
        .expect("write corrupt manifest");
    let bad_path = bad_dir.to_string_lossy().replace('\'', "''");
    let err = db
        .execute(&format!("RESTORE TABLE items FROM File('{bad_path}')"))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::BackupCorrupted, "{err}");
}

#[test]
fn backup_error_codes_cancellation_and_concurrency_limit() {
    let tmp = TempDb::new();
    let db_dir = tmp.path.join("db");
    let backup_root = tmp.path.join("backups");
    std::fs::create_dir_all(&backup_root).expect("create backup root");

    let cfg = coordinator::EngineConfig {
        backups: coordinator::BackupsConfig {
            allowed_paths: vec![backup_root.clone()],
            max_concurrent_jobs: 1,
            ..coordinator::BackupsConfig::default()
        },
        ..coordinator::EngineConfig::default()
    };
    let mut db = Connection::open_with_config(&db_dir, cfg).expect("open db with backup limit");
    db.execute(
        "CREATE TABLE big(id UInt64, pad String CODEC(NONE)) ENGINE = ColumnStore ORDER BY id;
         INSERT INTO big SELECT number, repeat('x', 4096) FROM numbers(64);
         INSERT INTO big SELECT number + 64, repeat('y', 4096) FROM numbers(64);",
    )
    .expect("seed throttled backup table");

    let bkp1 = backup_root
        .join("slow1")
        .to_string_lossy()
        .replace('\'', "''");
    let bkp2 = backup_root
        .join("slow2")
        .to_string_lossy()
        .replace('\'', "''");

    // Start an async, heavily throttled backup so it holds the single concurrency slot.
    db.execute(&format!(
        "BACKUP TABLE big TO File('{bkp1}') SETTINGS async = 1, id = 'slow_job_1', max_bandwidth = '1KiB', max_concurrency = 1"
    ))
    .expect("start slow async backup");

    // 6011 TOO_MANY_BACKUPS: second concurrent backup rejected while max_concurrent_jobs = 1.
    let err = db
        .execute(&format!(
            "BACKUP TABLE big TO File('{bkp2}') SETTINGS id = 'slow_job_2'"
        ))
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooManyBackups, "{err}");

    // 6010 BACKUP_WAS_CANCELLED: KILL BACKUP cancels the active throttled job.
    db.execute("KILL BACKUP 'slow_job_1'")
        .expect("kill active backup");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut observed_code = 0u64;
    while std::time::Instant::now() < deadline {
        let rows = db
            .query("SELECT status, error_code FROM system.backups WHERE id = 'slow_job_1'")
            .expect("query system.backups")
            .rows;
        if let Some(row) = rows.first() {
            let status = String::from_utf8_lossy(row[0].as_bytes().unwrap_or_default());
            if status == "cancelled" {
                if let Value::UInt64(code) = row[1] {
                    observed_code = code;
                }
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(
        observed_code,
        u64::from(ErrorCode::BackupWasCancelled.number())
    );
}

#[test]
fn rbac_error_codes_disabled() {
    let mut db = Connection::open_in_memory().expect("open in-memory db");
    let store = db.access_store().expect("access store");
    db.execute("CREATE USER admin WITH PASSWORD 'admin-pass' ADMIN")
        .expect("create initial admin");
    db.set_user("admin");
    db.execute(
        "CREATE USER locked WITH PASSWORD 'secret' DISABLE;
         CREATE USER expired WITH PASSWORD 'exp-secret' VALID UNTIL '2000-01-01 00:00:00';",
    )
    .expect("create disabled and expired users");
    let err = store.authenticate("locked", "secret").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccountDisabled, "{err}");

    let err = store.authenticate("expired", "exp-secret").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccountDisabled, "{err}");

    db.set_user("locked");
    let err = db.query("SELECT 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccountDisabled, "{err}");

    db.set_user("expired");
    let err = db.query("SELECT 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccountDisabled, "{err}");
}

#[test]
fn rbac_wave2_error_codes() {
    let mut admin = Connection::open_in_memory().expect("open in-memory db");
    let ctx = admin.server_context().expect("server context");
    admin
        .execute("CREATE USER admin WITH PASSWORD 'admin-pass' ADMIN")
        .expect("create initial admin");
    admin.set_user("admin");
    admin
        .execute(
            "CREATE USER tenant_a WITH PASSWORD 'tenant-pass';
             CREATE TABLE docs(id Int64, tenant String) ENGINE = MemoryStore;
             GRANT SELECT, INSERT, UPDATE, DELETE ON default.docs TO tenant_a;
             CREATE ROW POLICY tenant_a_only ON docs
                 FOR ALL
                 USING (tenant = 'a')
                 WITH CHECK (tenant = 'a')
                 TO tenant_a;
             CREATE SETTINGS PROFILE single_slot
                 SETTINGS max_concurrent_queries = 1 READONLY
                 TO tenant_a;
             CREATE QUOTA tiny_q
                 KEYED BY USER_NAME
                 FOR INTERVAL 1 MINUTE MAX queries = 2
                 TO tenant_a;",
        )
        .expect("seed Wave 2 objects");

    // 4007 ROW_POLICY_VIOLATION: inserting a row failing WITH CHECK as tenant_a.
    let mut s1 = Connection::open_with_context(&ctx).expect("open tenant_a session 1");
    s1.set_user("tenant_a");
    let err = s1.execute("INSERT INTO docs VALUES (1, 'b')").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::RowPolicyViolation, "{err}");

    // 6013 TOO_MANY_CONCURRENT_QUERIES: hold one streaming SELECT open on s1, reject s2.
    s1.execute("INSERT INTO docs VALUES (2, 'a')")
        .expect("allowed insert consumes query #2");
    admin.set_user("admin");
    admin
        .execute("ALTER QUOTA tiny_q FOR INTERVAL 1 MINUTE MAX queries = 10")
        .expect("raise quota before concurrency check");
    let stream = s1
        .query_stream("SELECT id FROM docs")
        .expect("open streaming query holding concurrency slot");
    let mut s2 = Connection::open_with_context(&ctx).expect("open tenant_a session 2");
    s2.set_user("tenant_a");
    let err = s2.query("SELECT 1").unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::TooManyConcurrentQueries,
        "{err}"
    );
    drop(stream);
    // Slot is released immediately on drop.
    assert!(s2.query("SELECT 1").is_ok());

    // 6012 QUOTA_EXCEEDED: tighten quota to 1 query and exhaust it.
    admin
        .execute("ALTER QUOTA tiny_q FOR INTERVAL 1 MINUTE MAX queries = 1")
        .expect("reset quota to 1 query");
    assert!(s2.query("SELECT 1").is_ok());
    let err = s2.query("SELECT 1").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::QuotaExceeded, "{err}");
}

#[test]
fn rolling_upgrade_error_codes() {
    // 2005 INCOMPATIBLE_FORMAT_VERSION: container format newer than binary's supported window.
    let err = coordinator::CONTAINER_FORMAT_WINDOW
        .check_read(99, "system-head.cdb")
        .unwrap_err();
    assert_eq!(
        err.error_code(),
        ErrorCode::IncompatibleFormatVersion,
        "{err}"
    );

    // 5015 INCOMPATIBLE_PROTOCOL_VERSION & 5016 CLUSTER_UPGRADE_BLOCKED: permanent registry check.
    assert_eq!(
        ErrorCode::from_number(5015),
        Some(ErrorCode::IncompatibleProtocolVersion)
    );
    assert_eq!(
        ErrorCode::from_number(5016),
        Some(ErrorCode::ClusterUpgradeBlocked)
    );
}
