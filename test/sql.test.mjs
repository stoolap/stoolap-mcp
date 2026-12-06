import { test } from "node:test";
import assert from "node:assert/strict";
import { isCreateTable, parse } from "../build/sql.js";
import { parseArgs } from "../build/cli.js";
import { allowed, resolveRoots, target } from "../build/roots.js";
import { mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const kind = (sql) => {
  const st = parse(sql);
  return "error" in st ? `error: ${st.error}` : st.kind;
};

test("statements are classified by their effect", () => {
  const cases = {
    "SELECT 1": "read",
    "  ( (SELECT 1) )": "read",
    "with c as (select 1) select * from c": "read",
    "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c": "write",
    "WITH c AS (SELECT 1) DELETE FROM t WHERE id IN (SELECT * FROM c)": "write",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r": "read",
    "SHOW TABLES": "read",
    "DESCRIBE t": "read",
    "EXPLAIN SELECT 1": "read",
    "EXPLAIN DELETE FROM t": "read",
    "EXPLAIN ANALYZE DELETE FROM t": "write",
    "EXPLAIN ANALYZE SELECT 1": "read",
    "EXPLAIN ANALYZE ANALYZE t": "admin",
    "EXPLAIN ANALYZE PRAGMA checkpoint": "pragma",
    "EXPLAIN COMMIT": "tx",
    "INSERT INTO t VALUES (1)": "write",
    "COPY t FROM '/tmp/x.csv'": "write",
    "CREATE TABLE t (id INTEGER)": "ddl",
    "TRUNCATE TABLE t": "ddl",
    "PRAGMA checkpoint": "pragma",
    "/**/PRAGMA checkpoint": "pragma",
    "SET isolation_level = 'SNAPSHOT'": "admin",
    "BEGIN": "tx",
    "VALUES (1)": "other",
    "/* x */ -- y\nSELECT 1": "read",
    "# comment\nDELETE FROM t": "write",
  };
  for (const [sql, k] of Object.entries(cases)) assert.equal(kind(sql), k, sql);
});

test("a CTE named like a verb is not taken for the main statement", () => {
  for (const name of ["show", "select", "desc", "describe", "values", "ſelect", "\"select\""]) {
    assert.equal(kind(`WITH ${name} AS (SELECT 1) DELETE FROM t`), "write", name);
    assert.equal(kind(`WITH ${name} AS (SELECT 1) SELECT * FROM ${name}`), "read", name);
    assert.equal(kind(`EXPLAIN ANALYZE WITH ${name} AS (SELECT 1) DELETE FROM t`), "write", name);
  }
  assert.equal(kind("WITH x AS (SELECT 1), values AS (SELECT 2) DELETE FROM t"), "write");
  assert.equal(kind("WITH x (select) AS (SELECT 1) DELETE FROM t"), "write");
  assert.equal(kind("WITH x AS (SELECT 1) VALUES (1)"), "other");
  assert.equal(kind("ſelect 1"), "other");
});

test("Unicode whitespace separates words, as in the engine lexer", () => {
  assert.equal(kind("WITH c AS (SELECT 1)\u0085INSERT INTO t SELECT * FROM c"), "write");
  assert.equal(kind("EXPLAIN ANALYZE\u0085DELETE FROM t"), "write");
  assert.equal(kind("\u0085COMMIT"), "tx");
  assert.equal(kind(" BEGIN"), "tx");
  assert.equal(kind("SELECT 1"), "read");
  assert.match(kind("﻿SELECT 1"), /byte order mark/);
});

test("a second statement is found past literals, identifiers and comments", () => {
  const single = [
    "SELECT 'a;b'",
    "SELECT 'it''s; fine'",
    "SELECT 'back\\'slash;'",
    'SELECT "odd;name" FROM t',
    "SELECT `odd;name` FROM t",
    "SELECT 1 -- ; DROP TABLE t",
    "SELECT 1 # ; DROP TABLE t",
    "SELECT 1 /* ; */",
    "SELECT 1;  -- trailing",
  ];
  for (const sql of single) assert.equal(kind(sql), "read", sql);

  const multi = [
    "SELECT 1; SELECT 2",
    "SELECT '\\''; DROP TABLE t; SELECT ''",
    // The engine reads # as a line comment, so the quote below opens no literal.
    "SELECT 1 # '\n; DROP TABLE t; --'",
    "SELECT 1 /* a */ ; DELETE FROM t",
    "SELECT 1;\u0085COMMIT",
  ];
  for (const sql of multi) assert.match(kind(sql), /multiple SQL statements/, sql);

  assert.match(kind("  ;  "), /empty/);
  assert.match(kind("SELECT 1\0; DROP TABLE t"), /NUL/);
});

test("CREATE TABLE, with or without AS SELECT, is told from other DDL", () => {
  const create = (sql) => isCreateTable(parse(sql));
  assert.equal(create("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER CHECK (v > 0))"), true);
  assert.equal(create("/* x */ create table t (id INTEGER PRIMARY KEY)"), true);
  assert.equal(create("CREATE TABLE t AS SELECT 1 AS a"), true);
  assert.equal(create("CREATE INDEX i ON t(a)"), false);
  assert.equal(create("CREATE VIEW v AS SELECT 1 AS a"), false);
});

test("parseArgs", () => {
  assert.deepEqual(parseArgs([], "v"), { kind: "run", options: { allowRoots: [], readOnly: false, maxRows: 1000 } });
  const r = parseArgs(
    ["--path", "./db", "--allow-root", "/a", "--allow-root", "/b", "--read-only", "--max-rows", "0", "--query-timeout", "500"],
    "v",
  );
  assert.deepEqual(r, {
    kind: "run",
    options: { path: "./db", allowRoots: ["/a", "/b"], readOnly: true, maxRows: 0, queryTimeoutMs: 500 },
  });
  assert.equal(parseArgs(["--allow-root"], "v").code, 2);
  assert.equal(parseArgs(["--max-rows", "-1"], "v").code, 2);
  assert.equal(parseArgs(["--query-timeout"], "v").code, 2);
  assert.equal(parseArgs(["--bogus"], "v").code, 2);
  assert.deepEqual(parseArgs(["--version"], "1.2.3"), { kind: "exit", code: 0, out: "1.2.3" });
});

test("open_database roots: real paths, no escape by .. or symlink", () => {
  const top = realpathSync(mkdtempSync(join(tmpdir(), "stoolap-roots-")));
  try {
    const root = join(top, "root");
    mkdirSync(join(root, "a"), { recursive: true });
    mkdirSync(join(top, "outside"));
    symlinkSync(join(top, "outside"), join(root, "link"));
    const roots = resolveRoots([root], undefined, "/", "/nonexistent-home");
    assert.deepEqual(roots, [root]);
    assert.ok(allowed(join(root, "a"), roots));
    assert.ok(allowed(join(root, "new", "db"), roots));
    assert.ok(allowed(`file://${join(root, "a")}?sync_mode=full`, roots));
    assert.ok(allowed("memory://", roots));
    assert.ok(allowed(":memory:", []));
    assert.ok(!allowed(join(root, "..", "outside"), roots));
    assert.ok(!allowed(join(root, "link", "db"), roots));
    assert.ok(!allowed(`${root}x`, roots));
    assert.ok(!allowed(join(top, "outside"), []));
    // The engine reads the scheme in any letter case.
    assert.ok(allowed(`FILE://${join(root, "a")}`, roots));
    assert.ok(!allowed(`FILE://${join(top, "outside")}`, roots));
    assert.ok(!allowed(`File://${join(top, "outside")}`, roots));
    assert.ok(allowed("MEMORY://", []));
    assert.ok(!allowed(`http://${join(root, "a")}`, roots));
    assert.deepEqual(target("Memory://x"), { kind: "memory" });
    assert.deepEqual(target("ftp://x"), { kind: "bad", scheme: "ftp" });
    assert.deepEqual(target(`File://${root}?sync_mode=full`), { kind: "file", dir: root });

    // --path counts as a root; without --allow-root and --path, the working
    // directory does, unless it is the home directory or holds it.
    assert.deepEqual(resolveRoots([], join(root, "a"), "/", "/h"), [join(root, "a")]);
    assert.deepEqual(resolveRoots([], ":memory:", root, "/h"), []);
    assert.deepEqual(resolveRoots([], undefined, root, "/nonexistent-home"), [root]);
    assert.deepEqual(resolveRoots([], undefined, "/", "/nonexistent-home"), []);
    assert.deepEqual(resolveRoots([], undefined, top, join(top, "root", "a")), []);
    assert.deepEqual(resolveRoots([], undefined, join(root, "a"), join(root, "a")), []);
    assert.throws(() => resolveRoots([join(top, "missing")], undefined, "/", "/h"));
  } finally {
    rmSync(top, { recursive: true, force: true });
  }
});
