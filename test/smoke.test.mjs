// End-to-end: spawns the built server over stdio and drives it with the MCP client.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { existsSync, mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";

const SERVER = join(dirname(fileURLToPath(import.meta.url)), "..", "build", "index.js");

async function connect(extraArgs = ["--path", ":memory:"], cwd = undefined) {
  const client = new Client({ name: "smoke", version: "0" });
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [SERVER, ...extraArgs],
    stderr: "pipe",
    cwd,
  });
  await client.connect(transport);
  return client;
}

async function call(client, name, args = {}) {
  const result = await client.callTool({ name, arguments: args });
  const text = result.content.map((c) => c.text).join("\n");
  return { ok: !result.isError, text };
}

async function rows(client, sql, params) {
  const r = await call(client, "query", { sql, params });
  assert.ok(r.ok, r.text);
  return JSON.parse(r.text).rows;
}

let client;
before(async () => {
  client = await connect();
});
after(async () => {
  await client.close();
});

test("initialize: server info, instructions, 16 tools, resources, prompt", async () => {
  assert.equal(client.getServerVersion().name, "stoolap");
  assert.match(client.getInstructions(), /engine 0\.5\.x/);
  const { tools } = await client.listTools();
  assert.deepEqual(tools.map((t) => t.name).sort(), [
    "begin_transaction",
    "close_database",
    "commit_transaction",
    "execute",
    "execute_batch",
    "explain",
    "get_schema",
    "list_functions",
    "list_tables",
    "open_database",
    "pragma",
    "query",
    "rollback_transaction",
    "savepoint",
    "verify",
    "version",
  ]);
  const byName = Object.fromEntries(tools.map((t) => [t.name, t]));
  assert.equal(byName.query.annotations.readOnlyHint, true);
  assert.equal(byName.execute.annotations.destructiveHint, true);
  const { resources } = await client.listResources();
  assert.deepEqual(resources.map((r) => r.uri).sort(), ["stoolap://schema", "stoolap://sql-reference"]);
  const { prompts } = await client.listPrompts();
  assert.deepEqual(prompts.map((p) => p.name), ["sql-assistant"]);
});

test("version reports engine 0.5, limits and the default timeout", async () => {
  const r = await call(client, "version");
  const v = JSON.parse(r.text);
  assert.match(v.engine, /^stoolap 0\.5\./);
  assert.equal(v.max_rows, 1000);
  assert.equal(v.query_timeout_ms, 30000);
  assert.equal(v.read_only, false);
});

test("execute, RETURNING, parameters, typed values", async () => {
  let r = await call(client, "execute", {
    sql: "CREATE TABLE users (id INTEGER PRIMARY KEY AUTO_INCREMENT, name TEXT NOT NULL, score FLOAT, created TIMESTAMP DEFAULT NOW(), emb VECTOR(3))",
  });
  assert.ok(r.ok, r.text);
  assert.deepEqual(JSON.parse(r.text), { affected_rows: 0 });

  r = await call(client, "execute", {
    sql: "INSERT INTO users (name, score, emb) VALUES ($1, $2, '[1, 0, 0]')",
    params: ["alice", 1.5],
  });
  assert.deepEqual(JSON.parse(r.text), { affected_rows: 1 });

  r = await call(client, "execute", {
    sql: "INSERT INTO users (name, score) VALUES (:name, :score) RETURNING id, name",
    params: { name: "bob", score: 2.5 },
  });
  assert.deepEqual(JSON.parse(r.text), { columns: ["id", "name"], rows: [[2, "bob"]], row_count: 1, truncated: false });

  const [[created, emb]] = await rows(client, "SELECT created, emb FROM users WHERE id = 1");
  assert.match(created, /^\d{4}-\d{2}-\d{2}T/);
  assert.deepEqual(emb, [1, 0, 0]);
});

test("duplicate column names and empty results keep their columns", async () => {
  const r = await call(client, "query", { sql: "SELECT a.id, b.id FROM users a JOIN users b ON a.id = b.id WHERE a.id = 1" });
  assert.deepEqual(JSON.parse(r.text).columns, ["id", "id"]);
  assert.deepEqual(JSON.parse(r.text).rows, [[1, 1]]);
  const e = JSON.parse((await call(client, "query", { sql: "SELECT id, name FROM users WHERE id < 0" })).text);
  assert.deepEqual(e, { columns: ["id", "name"], rows: [], row_count: 0, truncated: false });
});

test("NaN and Infinity survive JSON", async () => {
  const r = await rows(client, "SELECT CAST('NaN' AS FLOAT), CAST('Infinity' AS FLOAT), CAST('-Infinity' AS FLOAT)");
  assert.deepEqual(r, [["NaN", "Infinity", "-Infinity"]]);
});

test("row limit: server default and per call", async () => {
  let r = JSON.parse((await call(client, "query", { sql: "SELECT * FROM GENERATE_SERIES(1, 1500)" })).text);
  assert.equal(r.row_count, 1000);
  assert.equal(r.truncated, true);
  r = JSON.parse((await call(client, "query", { sql: "SELECT * FROM GENERATE_SERIES(1, 5)", max_rows: 3 })).text);
  assert.deepEqual(r.rows, [[1], [2], [3]]);
  assert.equal(r.truncated, true);
  r = JSON.parse((await call(client, "query", { sql: "SELECT * FROM GENERATE_SERIES(1, 3)", max_rows: 3 })).text);
  assert.equal(r.truncated, false);
});

test("upsert and engine errors come back as tool errors", async () => {
  let r = await call(client, "execute", {
    sql: "INSERT INTO users (id, name, score) VALUES (1, 'alice2', 9) ON CONFLICT (id) DO UPDATE SET score = EXCLUDED.score",
  });
  assert.ok(r.ok, r.text);
  assert.deepEqual(await rows(client, "SELECT score FROM users WHERE id = 1"), [[9]]);

  r = await call(client, "query", { sql: "SELECT nosuch FROM users" });
  assert.ok(!r.ok);
  r = await call(client, "query", { sql: "SELECT 9223372036854775807 + 1" });
  assert.ok(!r.ok);
  assert.match(r.text, /overflow/);
});

test("execute_batch is atomic outside a transaction", async () => {
  let r = await call(client, "execute_batch", {
    sql: "INSERT INTO users (name, score) VALUES ($1, $2)",
    params_array: [["carol", 3], ["dave", 4]],
  });
  assert.deepEqual(JSON.parse(r.text), { affected_rows: 2 });
  r = await call(client, "execute_batch", {
    sql: "INSERT INTO users (id, name) VALUES ($1, $2)",
    params_array: [[100, "x"], [1, "dup"]],
  });
  assert.ok(!r.ok);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users WHERE id = 100"), [[0]]);
  r = await call(client, "execute_batch", { sql: "SELECT $1", params_array: [[1]] });
  assert.ok(!r.ok);
});

test("routing guards", async () => {
  const refused = [
    ["query", "SELECT 1; SELECT 2", /multiple SQL statements/],
    ["query", "SELECT 1 # '\n; DROP TABLE users; --'", /multiple SQL statements/],
    ["query", "DELETE FROM users", /read-only statements/],
    ["query", "COMMIT", /begin_transaction/],
    ["execute", "BEGIN", /begin_transaction/],
    ["execute", "SELECT 1", /Use query/],
    ["execute", "PRAGMA checkpoint", /pragma tool/],
    ["execute", "/**/PRAGMA compact_threshold = 9", /pragma tool/],
    ["execute", "EXPLAIN ANALYZE PRAGMA compact_threshold = 7", /pragma tool/],
    ["execute", "\u0085COMMIT", /transaction control/],
    ["execute", "\u0085BEGIN", /transaction control/],
    ["execute", "VALUES (1)", /execute runs/],
    ["query", "WITH c AS (SELECT 99 AS id, 'x' AS n)\u0085INSERT INTO users (id, name) SELECT id, n FROM c", /read-only statements/],
    ["query", "EXPLAIN ANALYZE\u0085DELETE FROM users", /read-only statements/],
    ["query", "WITH show AS (SELECT 1) DELETE FROM users", /read-only statements/],
  ];
  for (const [tool, sql, re] of refused) {
    const r = await call(client, tool, { sql });
    assert.ok(!r.ok, sql);
    assert.match(r.text, re, sql);
  }
  const r = await call(client, "explain", { sql: "WITH show AS (SELECT 1) DELETE FROM users", analyze: true });
  assert.ok(!r.ok);
  assert.match(r.text, /refused for anything but reads/);
  assert.deepEqual(await rows(client, "SELECT 'a;b' AS s"), [["a;b"]]);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users"), [[4]]);
});

test("explain prints plan lines; analyze is refused for writes", async () => {
  let r = await call(client, "explain", { sql: "SELECT * FROM users WHERE id = 1" });
  assert.ok(r.ok, r.text);
  assert.match(r.text, /PkGet users/);
  r = await call(client, "explain", { sql: "SELECT * FROM users WHERE id = 1", analyze: true });
  assert.match(r.text, /actual time=/);
  assert.match(r.text, /^Paths: /m);
  r = await call(client, "explain", { sql: "DELETE FROM users", analyze: true });
  assert.ok(!r.ok);
  assert.match(r.text, /refused for anything but reads/);
  // A body starting with ANALYZE would turn plain EXPLAIN into EXPLAIN ANALYZE.
  for (const sql of ["ANALYZE DELETE FROM users", "/**/ANALYZE DELETE FROM users", "ANALYZE DROP TABLE users", "ANALYZE ROLLBACK"]) {
    r = await call(client, "explain", { sql });
    assert.ok(!r.ok, sql);
  }
  r = await call(client, "explain", { sql: "EXPLAIN SELECT 1" });
  assert.match(r.text, /without EXPLAIN/);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users"), [[4]]);
});

test("large integers: string parameters in, exact strings out", async () => {
  let r = await call(client, "query", { sql: "SELECT $1", params: [9007199254740993] });
  assert.ok(!r.ok);
  assert.match(r.text, /pass it as a string/);
  await call(client, "execute", { sql: "CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER)" });
  r = await call(client, "execute", { sql: "INSERT INTO big VALUES (1, $1)", params: ["9007199254740993"] });
  assert.ok(r.ok, r.text);
  assert.deepEqual(await rows(client, "SELECT v, id FROM big"), [["9007199254740993", 1]]);
  await call(client, "execute", { sql: "DROP TABLE big" });
  r = await call(client, "query", { sql: "SELECT $1", params: [1e20] });
  assert.ok(!r.ok);
  assert.match(r.text, /"100000000000000000000" for a FLOAT/);
  await call(client, "execute", { sql: "CREATE TABLE fl (id INTEGER PRIMARY KEY, f FLOAT)" });
  r = await call(client, "execute", { sql: "INSERT INTO fl VALUES (1, $1)", params: ["100000000000000000000"] });
  assert.ok(r.ok, r.text);
  assert.deepEqual(await rows(client, "SELECT f FROM fl"), [[1e20]]);
  await call(client, "execute", { sql: "DROP TABLE fl" });
});

test("transactions: query and execute join it; rollback, savepoints, commit", async () => {
  let r = await call(client, "begin_transaction", { isolation: "snapshot" });
  assert.ok(r.ok, r.text);
  r = await call(client, "begin_transaction");
  assert.match(r.text, /already open/);

  r = await call(client, "execute", { sql: "INSERT INTO users (name) VALUES ('temp')" });
  assert.ok(r.ok, r.text);
  r = await call(client, "execute_batch", { sql: "INSERT INTO users (name) VALUES ($1)", params_array: [["temp"]] });
  assert.ok(r.ok, r.text);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users WHERE name = 'temp'"), [[2]]);

  r = await call(client, "execute", { sql: "CREATE INDEX ix ON users(score)" });
  assert.ok(!r.ok);
  assert.match(r.text, /undone by ROLLBACK/);
  r = await call(client, "execute", { sql: "TRUNCATE TABLE users" });
  assert.match(r.text, /use DELETE/);
  r = await call(client, "execute", { sql: "CREATE TABLE ctas AS SELECT 1 AS a" });
  assert.ok(r.ok, r.text);
  r = await call(client, "execute", { sql: "/* x */ CREATE TABLE scratch (id INTEGER PRIMARY KEY)" });
  assert.ok(r.ok, r.text);
  assert.equal(JSON.parse((await call(client, "version")).text).transaction, "snapshot");

  // A failing set undoes the whole batch, and the transaction goes on.
  r = await call(client, "execute_batch", {
    sql: "INSERT INTO users (id, name) VALUES ($1, $2)",
    params_array: [[300, "b1"], [301, "b2"], [1, "dup"], [302, "b3"]],
  });
  assert.ok(!r.ok);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users WHERE id >= 300"), [[0]]);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users WHERE name = 'temp'"), [[2]]);

  r = await call(client, "rollback_transaction");
  assert.ok(r.ok, r.text);
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users WHERE name = 'temp'"), [[0]]);
  assert.deepEqual(JSON.parse((await call(client, "list_tables")).text).tables, ["users"]);

  await call(client, "begin_transaction");
  await call(client, "execute", { sql: "INSERT INTO users (name) VALUES ('keep')" });
  r = await call(client, "savepoint", { action: "create", name: "sp1" });
  assert.ok(r.ok, r.text);
  await call(client, "execute", { sql: "INSERT INTO users (name) VALUES ('drop_me')" });
  r = await call(client, "savepoint", { action: "rollback_to", name: "sp1" });
  assert.ok(r.ok, r.text);
  r = await call(client, "savepoint", { action: "release", name: "sp1" });
  assert.ok(r.ok, r.text);
  r = await call(client, "savepoint", { action: "create", name: "bad name" });
  assert.ok(!r.ok);
  r = await call(client, "commit_transaction");
  assert.ok(r.ok, r.text);
  assert.deepEqual(await rows(client, "SELECT name FROM users WHERE name IN ('keep', 'drop_me')"), [["keep"]]);

  r = await call(client, "commit_transaction");
  assert.match(r.text, /no transaction is open/);
  assert.equal(JSON.parse((await call(client, "version")).text).transaction, null);
  r = await call(client, "savepoint", { action: "create", name: "sp" });
  assert.match(r.text, /no transaction is open/);
});

test("schema tools and resources", async () => {
  await call(client, "execute", { sql: "CREATE TABLE orders (id INTEGER PRIMARY KEY, uid INTEGER REFERENCES users(id), total FLOAT, UNIQUE (uid, total))" });
  await call(client, "execute", { sql: "CREATE INDEX idx_score ON users(score)" });
  await call(client, "execute", { sql: "CREATE VIEW top AS SELECT name FROM users WHERE score > 2" });

  const list = JSON.parse((await call(client, "list_tables")).text);
  assert.deepEqual(list.tables.sort(), ["orders", "users"]);
  assert.deepEqual(list.views, ["top"]);

  let r = await call(client, "get_schema", { table: "orders" });
  assert.match(r.text, /CREATE TABLE orders/);
  assert.match(r.text, /FOREIGN KEY \(uid\) REFERENCES users\(id\)/);
  assert.match(r.text, /-- unique index \S+ on \(uid, total\): MULTICOLUMN/);
  assert.doesNotMatch(r.text, /CREATE TABLE users/);

  r = await call(client, "get_schema");
  assert.match(r.text, /-- index idx_score on \(score\): BTREE/);
  assert.match(r.text, /CREATE VIEW top/);

  r = await call(client, "get_schema", { table: "nosuch" });
  assert.ok(!r.ok);
  r = await call(client, "get_schema", { table: "top" });
  assert.match(r.text, /CREATE VIEW top/);

  // ANALYZE keeps statistics in _sys_ tables; they are not part of the schema.
  await call(client, "execute", { sql: "ANALYZE users" });
  assert.deepEqual(JSON.parse((await call(client, "list_tables")).text).tables.sort(), ["orders", "users"]);
  assert.doesNotMatch((await call(client, "get_schema")).text, /_sys_/);

  const schema = await client.readResource({ uri: "stoolap://schema" });
  assert.match(schema.contents[0].text, /CREATE TABLE users/);
  const ref = await client.readResource({ uri: "stoolap://sql-reference" });
  assert.match(ref.contents[0].text, /CREATE TABLE orders/);
  assert.match(ref.contents[0].text, /Stoolap SQL Reference \(engine 0\.5\.x\)/);
  assert.match(ref.contents[0].text, /## Window Functions/);
  const prompt = await client.getPrompt({ name: "sql-assistant" });
  assert.match(prompt.messages[0].content.text, /CREATE VIEW top/);
});

test("pragma: settings, reports, actions, validation", async () => {
  let r = await call(client, "pragma", { name: "checkpoint_interval" });
  assert.deepEqual(JSON.parse(r.text).rows, [[60]]);
  r = await call(client, "pragma", { name: "keep_snapshots", value: 5 });
  assert.deepEqual(JSON.parse(r.text).rows, [[5]]);
  r = await call(client, "pragma", { name: "memory_stats" });
  assert.ok(JSON.parse(r.text).columns.includes("table_name"));
  r = await call(client, "pragma", { name: "VACUUM" });
  assert.ok(r.ok, r.text);

  const bad = [
    [{ name: "keep_snapshots", value: "" }, /integer/],
    [{ name: "keep_snapshots", value: 1.5 }, /integer/],
    [{ name: "sync_mode", value: 2 }, /takes no value/],
    [{ name: "bogus" }, /unknown pragma/],
    [{ name: "restore", value: "not-a-timestamp" }, /snapshot timestamp/],
  ];
  for (const [args, re] of bad) {
    r = await call(client, "pragma", args);
    assert.ok(!r.ok, JSON.stringify(args));
    assert.match(r.text, re);
  }
});

test("SET isolation_level does not change what begin_transaction opens", async () => {
  await call(client, "execute", { sql: "SET isolation_level = 'SNAPSHOT'" });
  await call(client, "begin_transaction");
  const v = JSON.parse((await call(client, "version")).text);
  assert.equal(v.transaction, "read_committed");
  await call(client, "rollback_transaction");
  await call(client, "execute", { sql: "SET isolation_level = 'READ COMMITTED'" });
});

test("query timeout stops a long statement and the session goes on", async () => {
  let r = await call(client, "pragma", { name: "query_timeout", value: 50 });
  assert.ok(r.ok, r.text);
  r = await call(client, "query", {
    sql: "SELECT COUNT(*) FROM GENERATE_SERIES(1, 10000000) a CROSS JOIN GENERATE_SERIES(1, 1000) b",
  });
  assert.ok(!r.ok);
  assert.match(r.text, /cancelled/);
  await call(client, "pragma", { name: "query_timeout", value: 30000 });
  assert.deepEqual(await rows(client, "SELECT 1"), [[1]]);
});

test("list_functions", async () => {
  let r = await call(client, "list_functions", { category: "datetime" });
  assert.match(r.text, /DATEDIFF\(end, start\)/);
  r = await call(client, "list_functions");
  assert.match(r.text, /## Aggregate Functions/);
  assert.match(r.text, /## Vector Functions/);
});

test("JSON_EACH: the reference quotes the reserved column key, and that query runs", async () => {
  const r = await call(client, "list_functions", { category: "json" });
  const sql = r.text.match(/SELECT "key", value FROM JSON_EACH\(j\)/)?.[0];
  assert.ok(sql, r.text);
  const j = `'{"a":1,"b":[2]}'`;
  assert.deepEqual(await rows(client, sql.replace("(j)", `(${j})`)), [["a", "1"], ["b", "[2]"]]);
  const bare = await call(client, "query", { sql: `SELECT key, value FROM JSON_EACH(${j})` });
  assert.ok(!bare.ok);
  assert.match(bare.text, /'KEY' cannot be used here/);
});

test("AS OF: the reference puts the alias after it, and that order runs", async () => {
  const ref = (await client.readResource({ uri: "stoolap://sql-reference" })).contents[0].text;
  assert.match(ref, /FROM t \[AS OF TIMESTAMP '\.\.\.' \| AS OF TRANSACTION n\] \[AS a\]/);
  await call(client, "execute", { sql: "CREATE TABLE asof_t (id INTEGER PRIMARY KEY)" });
  await call(client, "execute", { sql: "INSERT INTO asof_t VALUES (1)" });
  assert.deepEqual(await rows(client, "SELECT a.id FROM asof_t AS OF TIMESTAMP '2999-01-01' AS a"), [[1]]);
  const before = await call(client, "query", { sql: "SELECT a.id FROM asof_t AS a AS OF TIMESTAMP '2999-01-01'" });
  assert.ok(!before.ok);
});

test("concurrent calls do not interleave inside a transaction", async () => {
  await call(client, "begin_transaction");
  const inserts = Array.from({ length: 20 }, (_, i) =>
    call(client, "execute", { sql: "INSERT INTO users (name) VALUES ($1)", params: [`c${i}`] }),
  );
  const results = await Promise.all([...inserts, call(client, "rollback_transaction")]);
  assert.ok(results.every((r) => r.ok));
  assert.deepEqual(await rows(client, "SELECT COUNT(*) FROM users WHERE name LIKE 'c%' AND name <> 'carol'"), [[0]]);
});

test("read-only mode refuses writes and allows reads and read transactions", async () => {
  const ro = await connect(["--path", ":memory:", "--read-only", "--max-rows", "2", "--query-timeout", "0"]);
  try {
    for (const [tool, args] of [
      ["execute", { sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)" }],
      ["execute", { sql: "COPY t FROM '/etc/hosts'" }],
      ["execute", { sql: "SET isolation_level = 'SNAPSHOT'" }],
      ["execute_batch", { sql: "INSERT INTO t VALUES ($1)", params_array: [[1]] }],
      ["pragma", { name: "checkpoint" }],
      ["pragma", { name: "keep_snapshots", value: 1 }],
      ["pragma", { name: "query_timeout", value: 0 }],
    ]) {
      const r = await call(ro, tool, args);
      assert.ok(!r.ok, JSON.stringify(args));
      assert.match(r.text, /read-only mode/);
    }
    for (const [tool, sql] of [
      ["query", "SELECT 1 # '\n; CREATE TABLE pwned (id INTEGER PRIMARY KEY); --'"],
      ["query", "WITH c AS (SELECT 1 AS id)\u0085CREATE TABLE pwned (id INTEGER PRIMARY KEY)"],
      ["query", "EXPLAIN ANALYZE\u0085CREATE TABLE pwned (id INTEGER PRIMARY KEY)"],
      ["explain", "ANALYZE CREATE TABLE pwned (id INTEGER PRIMARY KEY)"],
    ]) {
      const r = await call(ro, tool, { sql });
      assert.ok(!r.ok, sql);
    }
    let r;
    r = await call(ro, "explain", { sql: "INSERT INTO t VALUES (1)", analyze: true });
    assert.ok(!r.ok);
    assert.deepEqual(JSON.parse((await call(ro, "list_tables")).text).tables, []);

    const v = JSON.parse((await call(ro, "version")).text);
    assert.equal(v.read_only, true);
    assert.equal(v.max_rows, 2);
    assert.equal(v.query_timeout_ms, 0);

    r = await call(ro, "begin_transaction");
    assert.ok(r.ok, r.text);
    assert.equal(JSON.parse((await call(ro, "query", { sql: "SELECT * FROM GENERATE_SERIES(1, 5)" })).text).row_count, 2);
    // --max-rows caps what a call may ask for.
    assert.equal(JSON.parse((await call(ro, "query", { sql: "SELECT * FROM GENERATE_SERIES(1, 5)", max_rows: 4 })).text).row_count, 2);
    r = await call(ro, "commit_transaction");
    assert.ok(r.ok, r.text);
  } finally {
    await ro.close();
  }
});

test("a file database: query_timeout in the DSN, verify, data survives a restart", async () => {
  const dir = mkdtempSync(join(tmpdir(), "stoolap-mcp-"));
  try {
    const dsn = `file://${join(dir, "db")}?query_timeout=1234`;
    let c = await connect(["--path", dsn]);
    assert.equal(JSON.parse((await call(c, "version")).text).query_timeout_ms, 1234);
    await call(c, "execute", { sql: "CREATE TABLE k (id INTEGER PRIMARY KEY, v TEXT)" });
    await call(c, "execute_batch", { sql: "INSERT INTO k VALUES ($1, $2)", params_array: [[1, "a"], [2, "b"]] });
    let r = await call(c, "pragma", { name: "checkpoint" });
    assert.ok(r.ok, r.text);
    r = await call(c, "verify");
    const report = JSON.parse(r.text);
    assert.deepEqual(report.columns, ["table_name", "segment_id", "status", "blocks", "detail"]);
    assert.ok(report.rows.length > 0);
    assert.ok(report.rows.every((row) => row[2] === "ok"));
    await c.close();

    c = await connect(["--path", dsn, "--query-timeout", "0"]);
    assert.equal(JSON.parse((await call(c, "version")).text).query_timeout_ms, 0);
    assert.deepEqual(JSON.parse((await call(c, "query", { sql: "SELECT v FROM k ORDER BY id" })).text).rows, [["a"], ["b"]]);
    await c.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("without --path: nothing open until open_database, roots, close and reopen", async () => {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "stoolap-mcp-")));
  const c = await connect([], dir);
  try {
    let r = await call(c, "query", { sql: "SELECT 1" });
    assert.ok(!r.ok);
    assert.match(r.text, /no database open, use open_database/);
    let v = JSON.parse((await call(c, "version")).text);
    assert.equal(v.database, null);
    assert.equal(v.engine, null);
    assert.ok((await call(c, "list_functions")).ok);
    const schema = await c.readResource({ uri: "stoolap://schema" });
    assert.equal(schema.contents[0].text, "-- no database open\n");
    r = await call(c, "close_database");
    assert.ok(!r.ok);

    // The working directory is the root.
    const out = `${dir}-out`;
    for (const path of [join(dir, "..", `${dir.split("/").pop()}-out`), `FILE://${out}`, `File://${out}`]) {
      r = await call(c, "open_database", { path });
      assert.ok(!r.ok, path);
      assert.match(r.text, /outside the allowed directories/);
    }
    assert.ok(!existsSync(out));
    r = await call(c, "open_database", { path: "ftp://x" });
    assert.match(r.text, /unsupported scheme 'ftp'/);

    r = await call(c, "open_database", { path: "./db" });
    assert.ok(r.ok, r.text);
    assert.equal(JSON.parse(r.text).database.path, "./db");
    await call(c, "execute", { sql: "CREATE TABLE k (id INTEGER PRIMARY KEY)" });
    await call(c, "execute", { sql: "INSERT INTO k VALUES (7)" });
    v = JSON.parse((await call(c, "version")).text);
    assert.equal(v.database.read_only, false);
    assert.equal(v.query_timeout_ms, 30000);

    await call(c, "begin_transaction");
    r = await call(c, "open_database", { path: "memory://" });
    assert.match(r.text, /a transaction is open/);
    r = await call(c, "close_database");
    assert.match(r.text, /a transaction is open/);
    await call(c, "rollback_transaction");

    // Another in-memory database replaces it, then the file one opens again.
    r = await call(c, "open_database", { path: "memory://" });
    assert.ok(r.ok, r.text);
    assert.deepEqual(JSON.parse((await call(c, "list_tables")).text).tables, []);
    r = await call(c, "close_database");
    assert.ok(r.ok, r.text);
    assert.match((await call(c, "query", { sql: "SELECT 1" })).text, /no database open/);

    r = await call(c, "open_database", { path: join(dir, "db"), read_only: true });
    assert.ok(r.ok, r.text);
    assert.deepEqual(await rows(c, "SELECT id FROM k"), [[7]]);
    r = await call(c, "execute", { sql: "INSERT INTO k VALUES (8)" });
    assert.match(r.text, /read-only mode/);
  } finally {
    await c.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("--read-only: open_database only narrows, takes no DSN options, makes no database", async () => {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "stoolap-mcp-")));
  const c = await connect(["--read-only", "--allow-root", dir]);
  try {
    let r = await call(c, "open_database", { path: join(dir, "db"), read_only: false });
    assert.match(r.text, /read-only mode/);
    r = await call(c, "open_database", { path: `${join(dir, "db")}?sync_mode=full` });
    assert.match(r.text, /engine options/);
    r = await call(c, "open_database", { path: join(dir, "db") });
    assert.match(r.text, /does not make one/);
    r = await call(c, "open_database", { path: "memory://" });
    assert.ok(r.ok, r.text);
    assert.equal(JSON.parse(r.text).database.read_only, true);
  } finally {
    await c.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a locked database names its holder; close_database releases the lock", async () => {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "stoolap-mcp-")));
  const db = join(dir, "db");
  const a = await connect(["--path", db]);
  const b = await connect(["--allow-root", dir]);
  try {
    let r = await call(b, "open_database", { path: db });
    assert.ok(!r.ok);
    assert.match(r.text, /locked.*held by .*\(\d+\)/);
    assert.ok((await call(a, "close_database")).ok);
    r = await call(b, "open_database", { path: db });
    assert.ok(r.ok, r.text);
  } finally {
    await a.close();
    await b.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
