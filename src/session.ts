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

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { Database } from "@stoolap/node";
import { target } from "./roots.js";

export type Params = unknown[] | Record<string, unknown>;
export type Isolation = "read_committed" | "snapshot";

export interface RowSet {
  columns: string[];
  rows: unknown[][];
  row_count: number;
  truncated: boolean;
}

export interface SessionOptions {
  readOnly: boolean;
  maxRows: number;
  // undefined: 30 s unless the DSN sets query_timeout
  queryTimeoutMs?: number;
}

const DEFAULT_QUERY_TIMEOUT_MS = 30000;

export const NO_DB_ERR = "no database open, use open_database";

// The process holding a database's lock, from the PID in its db.lock.
function lockHolder(path: string): string | null {
  const t = target(path);
  if (t.kind !== "file") return null;
  let pid: string;
  try {
    pid = readFileSync(join(t.dir, "db.lock"), "utf8").trim();
  } catch {
    return null;
  }
  if (!/^\d+$/.test(pid)) return null;
  let name = "";
  try {
    name = readFileSync(`/proc/${pid}/comm`, "utf8").trim();
  } catch {
    try {
      name = execFileSync("ps", ["-o", "comm=", "-p", pid], { encoding: "utf8", timeout: 2000 }).trim();
    } catch {
      // the PID alone
    }
  }
  return name ? `${name} (${pid})` : pid;
}

// The driver returns VECTOR as Float32Array and TIMESTAMP as Date. JSON has
// no NaN or Infinity, and JSON.stringify would print them as null.
function toJsonValue(v: unknown): unknown {
  if (typeof v === "number" && !Number.isFinite(v)) return String(v);
  if (v instanceof Float32Array) return Array.from(v, (x) => (Number.isFinite(x) ? x : String(x)));
  if (v instanceof Date) return v.toISOString();
  if (typeof v === "bigint") return v.toString();
  return v;
}

// At most one database handle, shared by every tool. Stoolap keeps
// transaction state per handle, so a BEGIN stays open across tool calls until
// COMMIT or ROLLBACK. Calls run one at a time: MCP clients may send requests
// concurrently, and statements of one transaction must not interleave.
export class Session {
  // --read-only: every database opens read-only
  readonly serverReadOnly: boolean;
  readonly maxRows: number;
  private readonly queryTimeoutMs?: number;
  private current: { db: Database; path: string; readOnly: boolean; openedAt: string } | null = null;
  private inTx = false;
  private isolation: Isolation | null = null;
  private queue: Promise<unknown> = Promise.resolve();

  constructor(opts: SessionOptions) {
    this.serverReadOnly = opts.readOnly;
    this.maxRows = opts.maxRows;
    this.queryTimeoutMs = opts.queryTimeoutMs;
  }

  private get db(): Database {
    if (!this.current) throw new Error(NO_DB_ERR);
    return this.current.db;
  }

  get readOnly(): boolean {
    return this.current?.readOnly ?? this.serverReadOnly;
  }

  get database(): { path: string; read_only: boolean; opened_at: string } | null {
    const c = this.current;
    return c && { path: c.path, read_only: c.readOnly, opened_at: c.openedAt };
  }

  // Closes the open database first. A query_timeout in the DSN wins over the
  // default, not over --query-timeout.
  async open(path: string, readOnly: boolean): Promise<void> {
    const closed = this.current?.path;
    await this.close();
    let db: Database;
    try {
      db = await Database.open(path);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      const holder = /locked/i.test(msg) ? lockHolder(path) : null;
      const prev = closed ? ` (${closed} was closed first; nothing is open now)` : "";
      throw new Error(`${msg}${holder ? `: held by ${holder}` : ""}${prev}`);
    }
    const timeout =
      this.queryTimeoutMs ?? (/[?&]query_timeout=/.test(path) ? undefined : DEFAULT_QUERY_TIMEOUT_MS);
    try {
      if (timeout !== undefined) await db.exec(`PRAGMA query_timeout = ${timeout}`);
    } catch (e) {
      await db.close();
      throw e;
    }
    this.current = { db, path, readOnly: readOnly || this.serverReadOnly, openedAt: new Date().toISOString() };
  }

  // Releases the database and its lock. Nothing is open afterwards.
  async close(): Promise<boolean> {
    const c = this.current;
    if (!c) return false;
    this.current = null;
    this.inTx = false;
    this.isolation = null;
    await c.db.close();
    return true;
  }

  get txActive(): boolean {
    return this.inTx;
  }

  get txIsolation(): Isolation | null {
    return this.isolation;
  }

  run<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.queue.then(fn, fn);
    this.queue = next.catch(() => undefined);
    return next;
  }

  // The server's --max-rows caps every call; a call may only ask for fewer.
  // Infinity is for the server's own reports. The whole result is read
  // first: the driver's cursor opens on the main thread (stoolap-node#12).
  async rows(sql: string, params?: Params, maxRows?: number): Promise<RowSet> {
    const raw = await this.db.queryRaw(sql, params as never);
    const cap = this.maxRows > 0 ? this.maxRows : Infinity;
    const limit = maxRows === Infinity ? Infinity : Math.min(cap, maxRows ?? cap);
    const kept = raw.rows.length > limit ? raw.rows.slice(0, limit) : raw.rows;
    return {
      columns: raw.columns,
      rows: kept.map((r) => r.map(toJsonValue)),
      row_count: kept.length,
      truncated: kept.length < raw.rows.length,
    };
  }

  // Rows as objects, for small internal metadata queries.
  async objects(sql: string): Promise<Record<string, unknown>[]> {
    const raw = await this.db.queryRaw(sql);
    return raw.rows.map((r) =>
      Object.fromEntries(raw.columns.map((c, i) => [c, toJsonValue(r[i])])),
    );
  }

  async execute(sql: string, params?: Params): Promise<number> {
    return (await this.db.execute(sql, params as never)).changes;
  }

  async exec(sql: string): Promise<void> {
    await this.db.exec(sql);
  }

  // All or nothing. Outside a transaction the driver wraps the batch in its
  // own; inside one, a savepoint undoes the sets applied before a failure.
  batch(sql: string, paramsArray: unknown[][]): number {
    if (!this.inTx) return this.db.executeBatchSync(sql, paramsArray).changes;
    const sp = "stoolap_mcp_batch";
    this.db.execSync(`SAVEPOINT ${sp}`);
    const stmt = this.db.prepare(sql);
    try {
      let total = 0;
      for (const p of paramsArray) total += stmt.executeSync(p).changes;
      this.db.execSync(`RELEASE SAVEPOINT ${sp}`);
      return total;
    } catch (e) {
      this.db.execSync(`ROLLBACK TO SAVEPOINT ${sp}`);
      this.db.execSync(`RELEASE SAVEPOINT ${sp}`);
      throw e;
    } finally {
      stmt.finalize();
    }
  }

  // The level is always explicit: SET isolation_level changes the default.
  async begin(isolation: Isolation): Promise<void> {
    await this.db.exec(
      `BEGIN TRANSACTION ISOLATION LEVEL ${isolation === "snapshot" ? "SNAPSHOT" : "READ COMMITTED"}`,
    );
    this.inTx = true;
    this.isolation = isolation;
  }

  async end(commit: boolean): Promise<void> {
    try {
      await this.db.exec(commit ? "COMMIT" : "ROLLBACK");
    } finally {
      this.inTx = false;
      this.isolation = null;
    }
  }

  closeSync(): void {
    const c = this.current;
    if (!c) return;
    if (this.inTx) {
      try {
        c.db.execSync("ROLLBACK");
      } catch {
        // the handle is closed next either way
      }
      this.inTx = false;
    }
    this.current = null;
    c.db.closeSync();
  }
}
