#!/usr/bin/env node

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

import { createRequire } from "node:module";
import { homedir } from "node:os";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { parseArgs } from "./cli.js";
import { resolveRoots } from "./roots.js";
import { createServer } from "./server.js";
import { Session } from "./session.js";

const require = createRequire(import.meta.url);
const { version } = require("../package.json") as { version: string };

const parsed = parseArgs(process.argv.slice(2), version);
if (parsed.kind === "exit") {
  if (parsed.out) console.log(parsed.out);
  if (parsed.err) console.error(parsed.err);
  process.exit(parsed.code);
}
const opts = parsed.options;

let roots: string[];
try {
  roots = resolveRoots(opts.allowRoots, opts.path, process.cwd(), homedir());
} catch (e) {
  console.error(`error: --allow-root: ${e instanceof Error ? e.message : String(e)}`);
  process.exit(2);
}

const session = new Session({ readOnly: opts.readOnly, maxRows: opts.maxRows, queryTimeoutMs: opts.queryTimeoutMs });
if (opts.path !== undefined) await session.open(opts.path, opts.readOnly);

const server = createServer(session, version, roots);

let closing = false;
function shutdown(): void {
  if (closing) return;
  closing = true;
  try {
    session.closeSync();
  } catch {
    // exiting either way
  }
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
process.on("SIGHUP", shutdown);
server.server.onclose = shutdown;

await server.connect(new StdioServerTransport());
console.error(
  `stoolap-mcp ${version}: connected (path=${opts.path ?? "none"}, roots=${roots.join(":") || "none"}, readOnly=${opts.readOnly}, maxRows=${opts.maxRows}, queryTimeoutMs=${opts.queryTimeoutMs ?? "default"})`,
);
