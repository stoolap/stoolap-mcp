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

import { realpathSync } from "node:fs";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";

// Where open_database may open a database. Every check runs on real paths,
// after .. and symlinks are resolved.

// What a path opens, read as the driver and engine read it: "", :memory: and
// memory:// are in-memory (the driver); a string without :// is a file path
// (the driver adds file://); otherwise the scheme is what comes before the
// first ://, in any letter case (the engine). Any scheme but memory and file
// is refused. A file path drops its ?options and resolves against the
// working directory.
export type Target = { kind: "memory" } | { kind: "file"; dir: string } | { kind: "bad"; scheme: string };

export function target(path: string): Target {
  if (path === "" || path === ":memory:") return { kind: "memory" };
  const idx = path.indexOf("://");
  let rest = path;
  if (idx >= 0) {
    const scheme = path.slice(0, idx).toLowerCase();
    if (scheme === "memory") return { kind: "memory" };
    if (scheme !== "file") return { kind: "bad", scheme };
    rest = path.slice(idx + 3);
  }
  return { kind: "file", dir: resolve(rest.replace(/\?.*$/, "")) };
}

// The real path of p, or for a path not made yet, the real path of its
// nearest existing parent with the rest joined on.
export function realOf(p: string): string {
  let rest = "";
  let cur = resolve(p);
  for (;;) {
    try {
      return join(realpathSync(cur), rest);
    } catch {
      const up = dirname(cur);
      if (up === cur) return join(cur, rest);
      rest = rest === "" ? basename(cur) : join(basename(cur), rest);
      cur = up;
    }
  }
}

function within(p: string, root: string): boolean {
  const r = relative(root, p);
  return r === "" || (r !== ".." && !r.startsWith(`..${sep}`) && !isAbsolute(r));
}

// The --allow-root dirs and the --path database. With neither, the working
// directory: but never one that is the home directory or holds it ("/",
// "/home", "/Users"), where clients like Claude Desktop start servers.
export function resolveRoots(allowRoots: string[], pathArg: string | undefined, cwd: string, home: string): string[] {
  const roots = allowRoots.map((r) => realpathSync(resolve(cwd, r)));
  const t = pathArg === undefined ? undefined : target(pathArg);
  if (t?.kind === "file") roots.push(realOf(t.dir));
  if (allowRoots.length > 0 || pathArg !== undefined) return roots;
  const c = realOf(cwd);
  return within(realOf(home), c) ? [] : [c];
}

export function allowed(path: string, roots: string[]): boolean {
  const t = target(path);
  if (t.kind !== "file") return t.kind === "memory";
  const p = realOf(t.dir);
  return roots.some((r) => within(p, r));
}
