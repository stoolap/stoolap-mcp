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

export function isMemory(path: string): boolean {
  return path === "" || path === ":memory:" || path.startsWith("memory://");
}

// The directory a path or DSN names: file:// and the ?options dropped,
// resolved against the working directory as the engine does.
export function fileOf(path: string): string {
  const bare = path.replace(/^file:\/\//, "").replace(/\?.*$/, "");
  return resolve(bare);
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
  if (pathArg !== undefined && !isMemory(pathArg)) roots.push(realOf(fileOf(pathArg)));
  if (allowRoots.length > 0 || pathArg !== undefined) return roots;
  const c = realOf(cwd);
  return within(realOf(home), c) ? [] : [c];
}

export function allowed(path: string, roots: string[]): boolean {
  if (isMemory(path)) return true;
  const p = realOf(fileOf(path));
  return roots.some((r) => within(p, r));
}
