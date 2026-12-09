#!/usr/bin/env node
/**
 * Checks the built site (run build.mjs first) against itself and the code.
 *
 *   node check.mjs
 *
 *  - the copy of the shared BioLang design is intact;
 *  - every link and #anchor between pages resolves, and no page repeats an id;
 *  - every route the server serves is in the OpenAPI file, with the same
 *    methods, and the file has no route the server does not serve;
 *  - every setting the programs read is on the Configuration page, and every
 *    SOMER_ setting the pages name is one the code reads;
 *  - no {{placeholder}} is left in a page;
 *  - text colours the site uses are readable (WCAG AA) on its backgrounds.
 */
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { dirname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, "..");
const dist = join(here, "dist");
const failures = [];
const fail = (message) => failures.push(message);

if (!existsSync(join(dist, "index.html"))) {
  console.error("site/dist is missing: run node build.mjs first");
  process.exit(1);
}

// 1. The shared design.
try {
  execFileSync(process.execPath, [join(here, "design", "check.mjs")], { stdio: "pipe" });
} catch (error) {
  fail(String(error.stderr || error.message).trim());
}

// 2. Links and anchors.
const pages = readdirSync(dist).filter((f) => f.endsWith(".html"));
const ids = new Map();
for (const page of pages) {
  const html = readFileSync(join(dist, page), "utf8");
  const found = [...html.matchAll(/\sid="([^"]+)"/g)].map((m) => m[1]);
  const seen = new Set();
  for (const id of found) {
    if (seen.has(id)) fail(`${page}: id "${id}" is used twice`);
    seen.add(id);
  }
  ids.set(page, seen);
}
for (const page of pages) {
  const html = readFileSync(join(dist, page), "utf8");
  for (const [, url] of html.matchAll(/\s(?:href|src)="([^"]+)"/g)) {
    if (/^(https?:|mailto:)/.test(url)) continue;
    const [path, fragment] = url.split("#");
    const target = path === "" ? page : normalize(path.startsWith("/") ? path.slice(1) : path).replace(/\\/g, "/");
    if (!existsSync(join(dist, target))) {
      fail(`${page}: link to ${url}, which is not in the site`);
      continue;
    }
    if (fragment && target.endsWith(".html") && !ids.get(target)?.has(fragment))
      fail(`${page}: link to ${url}, but ${target} has no id "${fragment}"`);
  }
  if (/\{\{[^}]*\}\}/.test(html)) fail(`${page}: a {{placeholder}} was not filled in`);
}

// 3. Routes against the OpenAPI file.
const lib = readFileSync(join(repo, "crates", "somer-server", "src", "lib.rs"), "utf8");
const served = new Set();
for (let at = lib.indexOf(".route("); at !== -1; at = lib.indexOf(".route(", at + 1)) {
  let depth = 0;
  let end = at + ".route".length;
  for (; end < lib.length; end++) {
    if (lib[end] === "(") depth++;
    else if (lib[end] === ")" && --depth === 0) break;
  }
  const call = lib.slice(at, end);
  const path = call.match(/"([^"]+)"/)?.[1];
  if (!path) continue;
  for (const [, method] of call.matchAll(/\b(get|post|put|patch|delete)\(/g))
    served.add(`${method.toUpperCase()} ${path.replace(/\{\*/g, "{")}`);
}
const spec = parse(readFileSync(join(repo, "openapi", "somer-v1.yaml"), "utf8"));
const described = new Set();
for (const [path, item] of Object.entries(spec.paths))
  for (const method of ["get", "post", "put", "patch", "delete"]) if (item[method]) described.add(`${method.toUpperCase()} ${path}`);
if (served.size < 10) fail(`found only ${served.size} routes in lib.rs; has the router changed shape?`);
for (const route of served) if (!described.has(route)) fail(`the server serves ${route}, which the OpenAPI file does not describe`);
for (const route of described) if (!served.has(route)) fail(`the OpenAPI file describes ${route}, which the server does not serve`);

// 4. Settings.
const read = (...parts) => readFileSync(join(repo, ...parts), "utf8");
const settings = (text) => new Set([...text.matchAll(/\b(SOMER_[A-Z_]+)\b/g)].map((m) => m[1]));
const programs = [...new Set([...settings(read("crates", "somer-server", "src", "main.rs")), ...settings(read("crates", "somer-agent", "src", "main.rs"))])];
const configuration = readFileSync(join(dist, "configuration.html"), "utf8");
for (const name of programs) if (!configuration.includes(`<code>${name}</code></td>`)) fail(`configuration.html does not list ${name}`);
const known = new Set([...programs, ...settings(lib)]);
for (const page of pages)
  for (const name of settings(readFileSync(join(dist, page), "utf8")))
    if (!known.has(name)) fail(`${page} names ${name}, which no SOMER program reads`);

// 6. Contrast, in both modes, for the colour pairs site.css uses.
const tokens = readFileSync(join(here, "design", "tokens.css"), "utf8");
const block = (selector) => tokens.slice(tokens.indexOf(selector), tokens.indexOf("}", tokens.indexOf(selector)));
const modes = { light: block(":root,"), dark: block('[data-theme="dark"]') };
const hex = (css, name) => css.match(new RegExp(`--bl-${name}:\\s*(#[0-9a-f]{6})`, "i"))?.[1];
const luminance = (color) => {
  const [r, g, b] = [1, 3, 5].map((i) => parseInt(color.slice(i, i + 2), 16) / 255)
    .map((c) => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};
const ratio = (a, b) => {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
};
const PAIRS = [
  ["text", "bg"], ["dim", "bg"], ["accent", "bg"], ["text", "panel"], ["text", "panel-soft"],
  ["accent", "panel"], ["dim", "panel"], ["text", "amber-soft"],
];
for (const [mode, css] of Object.entries(modes))
  for (const [fg, bg] of PAIRS) {
    const value = ratio(hex(css, fg), hex(css, bg));
    if (!(value >= 4.5)) fail(`${mode}: --bl-${fg} on --bl-${bg} is ${value.toFixed(2)}:1, under 4.5:1`);
  }

if (failures.length) {
  console.error(`${failures.length} problem${failures.length === 1 ? "" : "s"}:\n  ${failures.join("\n  ")}`);
  process.exit(1);
}
console.log(`Site checks pass: ${pages.length} pages, ${served.size} routes, ${programs.length} settings.`);
