// Copyright 2025 Stoolap Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Reference texts for engine 0.5.2. Every behaviour stated here was run
// against the engine; keep it that way when editing.

export const INSTRUCTIONS = `Stoolap is an embedded SQL database (engine 0.5.x). Use these tools to work with it.

Tools:
- "open_database" opens a database (a directory, a DSN, or memory://) and closes the open one; "close_database" releases it. With none open, the other database tools return "no database open". "version" shows which one is open.
- "query" for SELECT, WITH ... SELECT, SHOW, DESCRIBE and EXPLAIN. Results come back as {columns, rows, row_count, truncated}; rows are cut at a row limit, so add LIMIT or aggregate instead of reading whole tables.
- "execute" for INSERT, UPDATE, DELETE, COPY, CREATE, ALTER, DROP, TRUNCATE, ANALYZE, VACUUM and SET. RETURNING makes it return rows.
- "execute_batch" runs one statement for many parameter sets. "explain" shows a plan.
- "get_schema" (all tables, or one with "table") before writing queries; "list_functions" for function signatures.
- One statement per call. Transactions only through begin_transaction, commit_transaction, rollback_transaction and savepoint; while one is open, query, execute and execute_batch run inside it.

SQL essentials:
- Types: INTEGER, FLOAT, TEXT, BOOLEAN, TIMESTAMP, JSON, VECTOR(N). A PRIMARY KEY column is INTEGER; composite PRIMARY KEY (a, b) is allowed.
- Parameters: $1, $2 or ? with an array, :name with an object. Use one style per statement ($n and ? together are an error too) and pass exactly as many positional values as the statement takes.
- Cast only with CAST(x AS type); "::" is not supported.
- Upsert: INSERT ... ON CONFLICT (cols) DO UPDATE SET c = EXCLUDED.c | DO NOTHING, or ON DUPLICATE KEY UPDATE c = EXCLUDED.c.
- A TEXT that reads as a number compares as that number; any other TEXT compared with a number gives NULL. Arithmetic and the number aggregates (SUM, AVG, MEDIAN, STDDEV, VARIANCE) refuse TEXT and BOOLEAN with an error, even TEXT that reads as a number, so CAST first; count true rows with COUNT(*) FILTER (WHERE b). A CAST the value cannot be read as is an error, not NULL. INTEGER overflow and FLOAT arithmetic overflow from finite operands are errors, division by zero is NULL. SUM over INTEGER is INTEGER, AVG is FLOAT.
- A condition (WHERE, HAVING, ON, CASE WHEN, CHECK, FILTER, AND/OR/NOT operands) must be BOOLEAN, INTEGER (non-zero is true) or NULL; FLOAT or TEXT is an error, so write f <> 0 or s <> ''.
- Unknown or ambiguous column names and table qualifiers are errors; name an aliased table by its alias. Double quotes always name a column ("x" with no such column is an error); strings take single quotes. A FROM may not name one table or alias twice: alias the second use of a table (FROM t JOIN t b ON ...).
- Every query may stop with "query cancelled" when it runs past the server's time limit: narrow it, or add an index.
- DDL inside a transaction: CREATE TABLE, with or without AS SELECT, rolls back with it; the server refuses the other DDL there because ALTER, CREATE INDEX and CREATE VIEW would persist after ROLLBACK and DROP TABLE would lose rows. TRUNCATE cannot run in a transaction; use DELETE.
- Results are JSON: an INTEGER of magnitude 2^53 or more comes back as a string holding its exact digits; pass such values as string parameters, and use CAST($1 AS INTEGER) when doing arithmetic on one (a TEXT parameter in arithmetic is an error). TIMESTAMP values come back to the millisecond, except a time outside 1677-09-21 to 2262-04-11, which comes back as RFC 3339 text with all its digits; CAST(ts AS TEXT) gives all digits.

Not supported: stored procedures, triggers, user-defined functions, GRANT/REVOKE, full-text search, materialized views, MERGE, UPDATE ... FROM, composite foreign keys, GROUPS window frames, EXCLUDE, a statement that is only VALUES (...).

Read stoolap://sql-reference or attach the "sql-assistant" prompt for the full reference with the live schema.`;

export const FUNCTION_SECTIONS: Record<string, string> = {
  aggregate: `## Aggregate Functions
COUNT(*), COUNT(expr), COUNT(DISTINCT expr)
SUM(expr) - INTEGER for INTEGER input (exact; "Integer overflow" error past the range), FLOAT for FLOAT; NULL for no rows; TEXT or BOOLEAN input is an error (count true rows with COUNT(*) FILTER (WHERE b))
AVG(expr) - always FLOAT
MIN(expr) / MAX(expr) - any type; NaN sorts above every number
FIRST(expr [ORDER BY ...]) / LAST(expr [ORDER BY ...]) - first / last value in that order, rows with equal keys ordered by the value; without ORDER BY, in the order rows are read
MEDIAN(expr)
STRING_AGG(expr [, separator] [ORDER BY ...]) - separator defaults to ','; GROUP_CONCAT is an alias
ARRAY_AGG(expr [ORDER BY ...]) - JSON array; NULL for no rows
In both, rows with equal ORDER BY keys are ordered by the value.
STDDEV / STDDEV_SAMP, VARIANCE / VAR_SAMP - sample (N-1); STDDEV_POP, VAR_POP - population (N)
AVG, MEDIAN, STDDEV and VARIANCE refuse TEXT and BOOLEAN input, as SUM does.

Every aggregate takes DISTINCT and FILTER (WHERE cond) and works as a window function with OVER.
GROUP BY ROLLUP(a, b), CUBE(a, b), GROUPING SETS((a, b), (a), ()); GROUPING(col) is 1 on super-aggregate rows. GROUPING(a, b) gives one bit per argument, the first most significant (GROUPING(a) * 2 + GROUPING(b)). GROUPING() also works inside expressions, HAVING and ORDER BY.`,

  window: `## Window Functions
ROW_NUMBER(), RANK(), DENSE_RANK(), NTILE(n)
LEAD(expr [, offset [, default]]), LAG(expr [, offset [, default]])
FIRST_VALUE(expr), LAST_VALUE(expr), NTH_VALUE(expr, n)
PERCENT_RANK(), CUME_DIST()

OVER ([PARTITION BY cols] [ORDER BY cols [NULLS FIRST|LAST]] [ROWS | RANGE BETWEEN ... AND ...])
Named windows: WINDOW w AS (...), v AS (...), used as OVER w or OVER (w ORDER BY ...).
Not supported: GROUPS frames, EXCLUDE.`,

  string: `## String Functions
UPPER, LOWER, LENGTH / CHAR_LENGTH (characters), CHAR(code)
CONCAT(a, b, ...), CONCAT_WS(sep, a, b, ...) (skips NULLs), a || b
SUBSTRING(s, start [, len]) / SUBSTR - 1-based; no FROM ... FOR form
TRIM / LTRIM / RTRIM(s [, chars]) - no LEADING/TRAILING keywords
REPLACE(s, from, to), REVERSE(s), LEFT(s, n), RIGHT(s, n), REPEAT(s, n)
SPLIT_PART(s, delim, n) - 1-based; an empty delimiter returns the whole string
POSITION(sub IN s), STRPOS(s, sub), INSTR(s, sub), LOCATE(sub, s) - 1-based, 0 if absent
LPAD(s, len, fill), RPAD(s, len, fill)
STARTS_WITH(s, p), ENDS_WITH(s, p), CONTAINS(s, sub) - BOOLEAN
REGEXP_REPLACE(s, pattern, replacement [, flags]) - $1 or \${name} in the replacement inserts a group. Without flags it replaces every match; with flags, only the first unless they include 'g'; 'i' ignores case.
REPEAT, LPAD, RPAD, REPLACE and REGEXP_REPLACE refuse results over 10 MB.

Patterns: LIKE [ESCAPE 'c'] (case-sensitive), ILIKE, GLOB, REGEXP / RLIKE, each with NOT.`,

  math: `## Math Functions
ABS, SIGN, ROUND(x [, decimals]) (half away from zero), FLOOR, CEILING / CEIL, TRUNCATE / TRUNC(x, decimals)
MOD(x, y) or x % y - keeps the fraction: MOD(-7.5, 2) = -1.5
POWER / POW, SQRT, EXP, LN, LOG(x) (base 10), LOG(base, x), LOG10, LOG2
PI(), RANDOM() (float in [0, 1)), SIN, COS, TAN (radians)

Arithmetic + - * / %; bitwise & | ^ ~ << >> (shift count 0-63). A TEXT or BOOLEAN operand is an error, even TEXT that reads as a number: CAST it first. INTEGER overflow, ABS and negation of the minimum included, is an error. FLOAT arithmetic whose finite operands give an infinite result is an error, and so is a FLOAT SUM or AVG past the range. Division by zero is NULL.`,

  datetime: `## Date/Time Functions
NOW() / CURRENT_TIMESTAMP (UTC), CURRENT_DATE, CURRENT_TIME
DATE_TRUNC(unit, ts) - year, quarter, month, week, day, hour, minute, second
TIME_TRUNC(duration, ts) - buckets such as '30s', '15m', '1h', '24h' (units ms, s, m, h), rounded down, also before 1970
EXTRACT(field FROM ts) - YEAR, MONTH, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, DOW (0 = Sunday), ISODOW, DOY, WEEK, QUARTER, EPOCH
YEAR(ts), MONTH(ts), DAY(ts), HOUR(ts), MINUTE(ts), SECOND(ts)
DATE_ADD(ts, n [, unit]) / DATE_SUB - default unit day
DATEDIFF(end, start) / DATE_DIFF - whole days, end minus start
TO_CHAR(ts, format) - YYYY, YY, MM, MON, MONTH, DD, DY, DAY, HH24, HH, HH12, MI, SS

INTERVAL: ts + INTERVAL '7 days', n * INTERVAL '1 hour', -INTERVAL '1 day'. Month and year steps follow the calendar (Jan 31 + 1 month = Feb 28). One unit per literal: '1 month 1 day' is an error.
Literals: TIMESTAMP '2026-01-01 12:00:00', DATE '2026-01-01', TIME '12:00:00'. Timestamps are UTC, in years 0000 to 9999; going past them is an error. A table stores nanoseconds from 1680-01-01 to 2254-01-01 and microseconds outside, where finer digits are an error. Results show milliseconds, but a time outside 1677-09-21 to 2262-04-11 comes back as RFC 3339 text with all its digits; CAST(ts AS TEXT) shows all digits.`,

  json: `## JSON Functions
JSON_EXTRACT(json, '$.path') - dot paths with [n] indexes, several in a row ('$.m[1][0]')
JSON_ARRAY_LENGTH(json [, path]), JSON_TYPE / JSON_TYPEOF(json [, path]), JSON_VALID(text), JSON_KEYS(json)
JSON_ARRAY(v, ...), JSON_OBJECT(k, v, ...)
JSON_SET(json, path, value [, path, value ...]) - sets, adding a missing key; JSON_INSERT only adds, JSON_REPLACE only replaces, JSON_REMOVE(json, path, ...) deletes. A TEXT value is stored as a string; pass CAST(x AS JSON) for an object or array. A path into a missing parent changes nothing.
JSON_EACH(json [, path]) in FROM - one row per array element or object member: "key" (index or name), value (JSON), type. KEY is a reserved word, so write the column "key" or j.key: SELECT "key", value FROM JSON_EACH(j). It cannot read a column of another table in the same FROM; use it in a subquery for that.
col -> 'key' returns JSON (chainable), col ->> 'key' returns TEXT, col -> 0 indexes an array.
JSON compares only with = and <>. Not available: JSON_CONTAINS, indexes on JSON paths.`,

  hash: `## Hash Functions
MD5, SHA1, SHA256, SHA384, SHA512 - hex digests; CRC32 - INTEGER`,

  conditional: `## Conditional Functions
COALESCE(a, b, ...), NULLIF(a, b), IFNULL(a, b), IIF(cond, a, b)
CASE x WHEN v THEN r ... ELSE d END, CASE WHEN cond THEN r ... ELSE d END`,

  type: `## Type and Comparison Functions
CAST(x AS INTEGER | FLOAT | TEXT | BOOLEAN | TIMESTAMP | JSON) - a value the type cannot read is an error, not NULL: CAST('abc' AS INTEGER), CAST('' AS INTEGER), CAST('1e3' AS INTEGER), CAST('2026-13-45' AS TIMESTAMP) and CAST('{bad' AS JSON) all fail. FLOAT to INTEGER truncates toward zero; a FLOAT out of INTEGER range is an error
TYPEOF(x) - 'INTEGER', 'FLOAT', 'TEXT', 'BOOLEAN', 'TIMESTAMP', 'JSON', 'VECTOR' or 'NULL'
COLLATE(x, 'BINARY' | 'NOCASE' | 'NOACCENT' | 'NUMERIC')
GREATEST(a, ...), LEAST(a, ...)

Comparison: TEXT that reads as a number compares as that number, other TEXT against a number is NULL. BOOLEAN and TIMESTAMP are not numbers. NaN equals NaN and sorts above every number; 0.0 equals -0.0. Mixed-type sort order: BOOLEAN, numbers, TEXT, TIMESTAMP.
NULL: IS [NOT] NULL, IS [NOT] DISTINCT FROM (NULL-safe equality), IS [NOT] TRUE / FALSE. NULL = NULL is NULL.`,

  vector: `## Vector Functions
VEC_DISTANCE_L2(a, b), VEC_DISTANCE_COSINE(a, b) (0..2), VEC_DISTANCE_IP(a, b) (negative inner product)
VEC_DIMS(v), VEC_NORM(v), VEC_TO_TEXT(v); a <=> b is L2 distance
VECTOR(N) values are written as '[0.1, 0.2, 0.3]' and returned as JSON arrays. Mismatched dimensions are an error, and so is a NaN or Infinity component in a VECTOR column. VECTOR compares only with = and <>.

k-NN: SELECT id, VEC_DISTANCE_COSINE(emb, '[...]') AS d FROM t ORDER BY d LIMIT 10
HNSW: CREATE INDEX i ON t(emb) USING HNSW WITH (metric = 'cosine', m = 32, ef_construction = 200, ef_search = 128). metric 'l2' (default), 'cosine' or 'ip' must match the query's distance function, or the query scans.
EMBED(text) exists only in engine builds with the semantic feature: a 384-dimension embedding computed locally.`,

  system: `## System and Table-Valued Functions
VERSION(), CURRENT_TRANSACTION_ID() (NULL outside a transaction), SLEEP(seconds)
GENERATE_SERIES(start, stop [, step]) in FROM, up to 10,000,000 rows (more is an error):
  SELECT * FROM GENERATE_SERIES(1, 10) AS gs(value)
  SELECT * FROM GENERATE_SERIES(TIMESTAMP '2026-01-01', TIMESTAMP '2026-12-31', INTERVAL '1 month')`,
};

export const SQL_REFERENCE = `## Stoolap SQL Reference (engine 0.5.x)

### Types
INTEGER (64-bit), FLOAT (64-bit), TEXT (UTF-8), BOOLEAN, TIMESTAMP (UTC, years 0000-9999; ns from 1680 to 2253, µs outside), JSON, VECTOR(N) (f32).
No BLOB, ARRAY, ENUM, DATE-only or INTERVAL column types. A single-column PRIMARY KEY must be INTEGER.

### Statements
- SELECT [DISTINCT [ON (exprs)]] ... FROM t [AS OF TIMESTAMP '...' | AS OF TRANSACTION n] [AS a] [JOIN ...] [WHERE] [GROUP BY ... | ROLLUP | CUBE | GROUPING SETS] [HAVING] [WINDOW w AS (...), ...] [ORDER BY ... [NULLS FIRST|LAST]] [LIMIT n [OFFSET m]]
- Set operations UNION [ALL], INTERSECT [ALL], EXCEPT [ALL]; INTERSECT binds tighter. ORDER BY / LIMIT apply to the whole result.
- Rows of a table tied on every ORDER BY key come in row id order (the INTEGER PRIMARY KEY, or insertion order without one), ASC or DESC, with or without LIMIT.
- INSERT INTO t [(cols)] VALUES (...), ... | SELECT ... [ON CONFLICT [(cols)] DO UPDATE SET c = EXCLUDED.c [WHERE ...] | DO NOTHING] [RETURNING ...]
- ON DUPLICATE KEY UPDATE c = EXCLUDED.c is also accepted and updates a row met twice again. ON CONFLICT DO UPDATE refuses to touch one row twice in a statement.
- UPDATE t SET c = expr, ... [WHERE] [RETURNING]. An INTEGER primary key can be updated (ON UPDATE CASCADE follows). No UPDATE ... FROM.
- DELETE FROM t [WHERE] [RETURNING]
- WITH [RECURSIVE] ... before SELECT, INSERT, UPDATE, DELETE, and inside subqueries. A CTE that reads itself takes UNION ALL only, no ORDER BY, LIMIT or OFFSET (end it with WHERE), and fails if it still adds rows after 10,000 iterations.
- TRUNCATE TABLE t; COPY t [(cols)] FROM '/path' WITH (FORMAT CSV | JSON, HEADER true, DELIMITER ',', NULL '') reads a file on the server host.
- Subqueries: scalar, IN, EXISTS, ANY/SOME/ALL, row comparisons (a, b) IN (SELECT x, y ...), correlated (also in JOIN ON), derived tables.
- Joins: INNER, LEFT, RIGHT, FULL, CROSS, NATURAL, ON or USING. One FROM names each table or alias once: a self-join aliases the second use (FROM t JOIN t b).
- Writing one column twice in an INSERT column list or an UPDATE SET is an error. Text after a complete statement is a parse error.

### DDL
- CREATE TABLE [IF NOT EXISTS] t (col type [PRIMARY KEY] [AUTO_INCREMENT] [NOT NULL] [UNIQUE] [DEFAULT v] [CHECK (...)] [REFERENCES p(col) [ON DELETE|UPDATE CASCADE | SET NULL | RESTRICT | NO ACTION]], ..., [PRIMARY KEY (a, b)], [CHECK (...)], [FOREIGN KEY (c) REFERENCES p(col)]) [CLUSTER BY (cols)]. One PRIMARY KEY per table; AUTO_INCREMENT only on the INTEGER PRIMARY KEY; one DEFAULT and one CHECK per column.
- CREATE TABLE t AS SELECT ... - fails as a whole, leaving no table, when a row does not fit its column's type
- Foreign keys are single-column; self-references are allowed. DROP TABLE is refused while another table references it, unless DROP TABLE t CASCADE.
- ALTER TABLE t ADD COLUMN c type [NOT NULL] [DEFAULT v] [CHECK (...)] | DROP COLUMN c | RENAME COLUMN a TO b | MODIFY COLUMN c type [NOT NULL] [DEFAULT v] [CHECK (...)] | ALTER [COLUMN] c DROP DEFAULT | ALTER [COLUMN] c DROP CHECK | RENAME TO n | CLUSTER BY (cols) | DROP CLUSTER BY | AUTO_INCREMENT = n
- ADD COLUMN and MODIFY COLUMN run a CHECK over every existing row first and refuse the statement if one fails. MODIFY COLUMN converts existing rows, refuses a change that breaks NOT NULL or UNIQUE, and keeps the DEFAULT and CHECK it does not restate; NOT NULL is dropped unless restated. Neither takes UNIQUE, PRIMARY KEY, AUTO_INCREMENT or REFERENCES.
- CREATE [UNIQUE] INDEX [IF NOT EXISTS] i ON t(a [, b]) [USING BTREE | HASH | BITMAP | HNSW] [WITH (...)]; DROP INDEX [IF EXISTS] i ON t
- Default index type: BTREE for INTEGER, FLOAT, TIMESTAMP and TEXT; HASH for JSON; BITMAP for BOOLEAN; HNSW for VECTOR. One index per column.
- CREATE VIEW [IF NOT EXISTS] v AS SELECT ...; DROP VIEW [IF EXISTS] v. Views are read-only and take no parameters or AS OF.

### Transactions
- begin_transaction with READ COMMITTED (default: each statement sees the latest commits) or SNAPSHOT (the view at BEGIN).
- savepoint create / rollback_to (keeps the savepoint) / release (drops it and later ones).
- A failed statement is undone and leaves the transaction open. Unique violations are reported when the statement ends.
- Inside a transaction CREATE TABLE, with or without AS SELECT, rolls back; ALTER TABLE, CREATE INDEX and CREATE VIEW would persist and DROP TABLE would lose rows, so the server refuses them. TRUNCATE, COPY and VACUUM are refused by the engine; use DELETE to empty a table there.

### Temporal queries
SELECT ... FROM t AS OF TIMESTAMP '...' | AS OF TRANSACTION n, also in joins and subqueries. An alias follows AS OF: FROM t AS OF TIMESTAMP '...' AS a. All AS OF clauses resolve against the statement's start. Points older than the history kept (VACUUM, TRUNCATE, sealing and compaction cut it) give an error.

### Errors instead of guesses
Unknown or ambiguous columns and qualifiers, a double-quoted name no column carries, one table or alias named twice in FROM, a missing or extra positional parameter, $n and ? in one statement, a fractional LIMIT, a FLOAT or TEXT condition, arithmetic or a number aggregate over TEXT or BOOLEAN, a CAST the value cannot be read as, an unknown PRAGMA or SET name, and INTEGER or FLOAT overflow are errors. A :name the object does not give binds NULL. A runtime error fails the whole statement wherever it occurs.

### Metadata and plans
SHOW TABLES, SHOW VIEWS, SHOW INDEXES FROM t, SHOW CREATE TABLE t, SHOW CREATE VIEW v, DESCRIBE t (Extra shows auto_increment and the column's CHECK; table CHECKs and foreign key targets only in SHOW CREATE TABLE).
EXPLAIN prints one plan step per row (column "plan"). A line starting with "else" is the fallback used when the step above cannot run. EXPLAIN ANALYZE runs the statement, adds (actual time=..., rows=...) to the top line and ends with "Paths: ..." naming the paths taken.
ANALYZE t collects optimizer statistics into the tables _sys_table_stats and _sys_column_stats; do not write to them. VACUUM [t] removes deleted rows and old versions and discards AS OF history.

### PRAGMA (pragma tool)
- Settings: checkpoint_interval (s, 60), compact_threshold (4), target_volume_rows (1048576, min 65536), keep_snapshots (3), hot_max_rows (262144, 0 off), hot_max_bytes (0 off), group_cache_mb (64), index_cache_mb (16), index_build_mb (64), query_timeout (ms for this session, 0 off)
- Read-only: sync_mode (0 none, 1 normal, 2 full), wal_flush_trigger; set them in the DSN
- Reports: volume_stats, memory_stats, group_cache_stats, index_stats, index_read_stats, verify (reads every volume and reports ok, damaged, unreadable or failed per segment; changes nothing)
- Actions: checkpoint, snapshot, restore [= 'YYYYMMDD-HHMMSS.fff'], vacuum, index_backfill [= n]

### Storage notes
Recent rows live in a row store; checkpoints seal older rows into compressed column volumes. Single-column BTREE indexes on INTEGER, FLOAT, TIMESTAMP or TEXT, and HASH indexes on TEXT, also reach sealed rows; other indexes on sealed rows fall back to pruned scans. If a volume file is damaged or missing, statements on that table fail with an error naming it, and other tables keep working.

### Not supported
Stored procedures, triggers, user-defined functions, GRANT/REVOKE, full-text search, materialized views, LISTEN/NOTIFY, MERGE, UPDATE ... FROM, composite foreign keys, GROUPS frames, EXCLUDE, the :: cast, START TRANSACTION, a statement that is only VALUES (...) or TABLE t, compound interval literals.`;
