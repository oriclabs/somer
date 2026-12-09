#!/usr/bin/env node
/**
 * Runs the examples on the API page against a real server.
 *
 *   cargo build -p somer-server
 *   node build.mjs && node check-examples.mjs
 *
 * Starts somer-server in development mode on a spare port, with an empty
 * data directory, and runs every <pre class="example"> block of
 * dist/api.html in one bash session, in order, as a reader would paste
 * them. Each block must succeed, and its output must contain the block's
 * data-expect text when it has one. Needs bash, curl, jq and BioLang's bl
 * (SOMER_BIOLANG_BIN, or bl on the PATH). SOMER_SERVER_BIN overrides the
 * server binary; BASH overrides the shell.
 */
import { spawn, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const exe = process.platform === "win32" ? ".exe" : "";
const server = process.env.SOMER_SERVER_BIN || join(here, "..", "target", "debug", `somer-server${exe}`);
if (!existsSync(server)) {
  console.error(`${server} is missing: run cargo build -p somer-server first`);
  process.exit(1);
}

const unescape = (text) =>
  text.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&amp;/g, "&");
const html = readFileSync(join(here, "dist", "api.html"), "utf8");
const examples = [...html.matchAll(/<pre class="example"(?: data-expect="([^"]*)")?><code>([\s\S]*?)<\/code><\/pre>/g)]
  .map(([, expect, code]) => ({ expect: expect && unescape(expect), code: unescape(code) }));
if (examples.length < 5) {
  console.error(`found only ${examples.length} examples in dist/api.html`);
  process.exit(1);
}

const port = await new Promise((done) => {
  const probe = createServer().listen(0, "127.0.0.1", () => {
    const { port } = probe.address();
    probe.close(() => done(port));
  });
});
const data = mkdtempSync(join(tmpdir(), "somer-examples-"));
const env = { ...process.env, SOMER_DEV_MODE: "true", SOMER_BIND: `127.0.0.1:${port}`, SOMER_DATA_DIR: data, RUST_LOG: "somer_server=info", NO_COLOR: "1" };
delete env.SOMER_TOKENS;
delete env.SOMER_EXECUTION_MODE;
const child = spawn(server, [], { env, stdio: ["ignore", "pipe", "pipe"] });
let log = "";
const token = await new Promise((done, failed) => {
  const timer = setTimeout(() => failed(new Error(`the server printed no token:\n${log}`)), 30_000);
  const read = (chunk) => {
    log += chunk;
    const found = log.match(/user token is (\S+)/);
    if (found) {
      clearTimeout(timer);
      done(found[1]);
    }
  };
  child.stdout.on("data", read);
  child.stderr.on("data", read);
  child.on("exit", (code) => failed(new Error(`the server stopped (${code}):\n${log}`)));
});

let failures = 0;
try {
  const marker = (i) => `@@@ example ${i} @@@`;
  const script = ["set -euo pipefail", `export SOMER=http://127.0.0.1:${port}`, `export TOKEN=${token}`]
    .concat(examples.flatMap(({ code }, i) => [`echo '${marker(i)}'`, code, "echo"]))
    .join("\n");
  const run = spawnSync(process.env.BASH || "bash", ["-c", script], { encoding: "utf8", timeout: 180_000 });
  const outputs = run.stdout.split(/^@@@ example \d+ @@@$/m).slice(1);
  examples.forEach(({ expect, code }, i) => {
    const first = code.split("\n")[0];
    if (i >= outputs.length) {
      failures++;
      console.error(`did not run: ${first}`);
    } else if (expect && !outputs[i].includes(expect)) {
      failures++;
      console.error(`${first}\n  expected output containing ${expect}, got:\n${outputs[i].trim()}`);
    } else {
      console.log(`ok  ${first}`);
    }
  });
  if (run.status !== 0) {
    failures++;
    console.error(`bash exited with ${run.status ?? run.signal}:\n${run.stderr}`);
  }
} finally {
  child.kill();
  await new Promise((done) => (child.exitCode !== null ? done() : child.on("exit", done)));
  rmSync(data, { recursive: true, force: true });
}
if (failures) process.exit(1);
console.log(`All ${examples.length} examples ran against a real server.`);
