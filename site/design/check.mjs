#!/usr/bin/env node
// Copied into each site by biolang-website/design/sync.mjs. Fails if that
// site's copy of the shared design was edited there or only partly updated.
// Change the design in biolang-website/design and sync it again.
import { readFileSync, existsSync } from "node:fs";
import { createHash } from "node:crypto";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const lock = JSON.parse(readFileSync(join(here, "design.lock.json"), "utf8"));
const bad = [];
for (const [name, expected] of Object.entries(lock.files)) {
  const file = join(here, name);
  if (!existsSync(file)) {
    bad.push(`${name} is missing`);
    continue;
  }
  // Text is hashed with its line endings normalised: a checkout that converts
  // them must not read as an edit.
  let data = readFileSync(file);
  if (!name.endsWith(".woff2")) data = Buffer.from(data.toString("utf8").split("\r\n").join("\n"));
  if (createHash("sha256").update(data).digest("hex") !== expected) bad.push(`${name} differs from the synced copy`);
}
if (bad.length) {
  console.error(`Shared design copy is not intact:\n  ${bad.join("\n  ")}`);
  process.exit(1);
}
console.log(`Shared design copy is intact (${Object.keys(lock.files).length} files).`);
