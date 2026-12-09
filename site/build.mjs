#!/usr/bin/env node
/**
 * Builds the SOMER website into site/dist.
 *
 *   node build.mjs
 *
 * Each page in pages/ is wrapped in the shared frame (header, footer, the
 * BioLang design). The API reference in api.html is generated from
 * openapi/somer-v1.yaml, the same contract the server is built against, so
 * the page cannot describe an API the file does not.
 */
import { cpSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, "..");
const dist = join(here, "dist");
const specFile = join(repo, "openapi", "somer-v1.yaml");
const spec = parse(readFileSync(specFile, "utf8"));

const NAV = [
  ["run.html", "Run"],
  ["configuration.html", "Configuration"],
  ["security.html", "Security"],
  ["api.html", "API"],
];

export const esc = (text) =>
  String(text).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** The page's own settings, from the comment it starts with. */
function frontMatter(source, file) {
  const match = source.match(/^<!--\n([\s\S]*?)\n-->\n/);
  if (!match) throw new Error(`${file} must start with a <!-- title: ... description: ... --> comment`);
  const meta = {};
  for (const line of match[1].split("\n")) {
    const at = line.indexOf(":");
    if (at > 0) meta[line.slice(0, at).trim()] = line.slice(at + 1).trim();
  }
  if (!meta.title || !meta.description) throw new Error(`${file} needs a title and a description`);
  return { meta, body: source.slice(match[0].length) };
}

function frame(file, meta, body) {
  const title = file === "index.html" ? meta.title : `${meta.title} - SOMER`;
  // The 404 page is served at whatever address was missing, however deep,
  // so its links start from the site root.
  const base = file === "404.html" ? "/" : "";
  const nav = NAV.map(([href, label]) =>
    `<a href="${base}${href}"${href === file ? ' aria-current="page"' : ""}>${label}</a>`).join("");
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>${esc(title)}</title>
  <meta name="description" content="${esc(meta.description)}">
  <meta name="theme-color" content="#f3f5f4" media="(prefers-color-scheme: light)">
  <meta name="theme-color" content="#101623" media="(prefers-color-scheme: dark)">
  <script src="${base}design/theme.js"></script>
  <link rel="stylesheet" href="${base}design/tokens.css">
  <link rel="stylesheet" href="${base}design/base.css">
  <link rel="stylesheet" href="${base}site.css">
</head>
<body>
<a class="skip" href="#main">Skip to the page</a>
<header><div class="top"><a class="brand" href="${base}index.html">SOMER</a><nav aria-label="Site">${nav}<a href="https://biolang.dev/">BioLang</a></nav><button class="mode" id="mode" type="button">Dark mode</button></div><div class="bl-read" aria-hidden="true"></div></header>
<main id="main">
${body.trim()}
</main>
<footer><div class="footer-inner"><span>SOMER ${esc(spec.info.version)}, the job server for BioLang Studio and Desktop</span><a href="${base}api.html">API</a><a href="${base}openapi/somer-v1.yaml">OpenAPI file</a><a href="https://biolang.dev/">biolang.dev</a><a href="https://studio.biolang.dev/">Studio</a></div></footer>
<script src="${base}design/read.js"></script>
<script src="${base}site.js"></script>
</body>
</html>
`;
}

// ---------------------------------------------------------------- API page

const refName = (ref) => ref.split("/").pop();
const resolve = (item) => (item && item.$ref ? spec.components.parameters[refName(item.$ref)] : item);
const code = (text) => `<code>${esc(text)}</code>`;

function typeText(schema = {}) {
  if (schema.$ref) {
    const name = refName(schema.$ref);
    return `<a href="#schema-${name.toLowerCase()}">${name}</a>`;
  }
  if (schema.enum) return "one of " + schema.enum.map(code).join(", ");
  if (schema.type === "array") return "array of " + typeText(schema.items);
  if (schema.type === "object" && schema.additionalProperties)
    return schema.additionalProperties === true ? "map" : "map of " + typeText(schema.additionalProperties);
  if (schema.type) return schema.type + (schema.format ? ` (${esc(schema.format)})` : "");
  return "any";
}

function limits(schema = {}) {
  const out = [];
  const { minimum: lo, maximum: hi } = schema;
  if (lo !== undefined && hi !== undefined) out.push(`${lo} to ${hi}`);
  else if (lo !== undefined) out.push(`at least ${lo}`);
  else if (hi !== undefined) out.push(`at most ${hi}`);
  if (schema.maxItems !== undefined) out.push(`at most ${schema.maxItems} items`);
  if (schema.maxProperties !== undefined) out.push(`at most ${schema.maxProperties} entries`);
  if (schema.pattern) out.push(`matches ${code(schema.pattern)}`);
  if (schema.default !== undefined) out.push(`default ${code(JSON.stringify(schema.default))}`);
  return out;
}

function describe(schema = {}, required = false) {
  const parts = [];
  if (required) parts.push("Required.");
  if (schema.description) parts.push(esc(schema.description));
  const bounds = limits(schema);
  if (bounds.length) parts.push(bounds.join(", ").replace(/^./, (c) => c.toUpperCase()) + ".");
  return parts.join(" ");
}

function fieldRows(schema, prefix = "") {
  const required = new Set(schema.required || []);
  const rows = [];
  for (const [name, field] of Object.entries(schema.properties || {})) {
    const full = prefix + name;
    rows.push(`<tr><td>${code(full)}</td><td>${typeText(field)}</td><td>${describe(field, required.has(name))}</td></tr>`);
    if (field.type === "object" && field.properties) rows.push(...fieldRows(field, full + "."));
  }
  return rows;
}

const table = (head, rows) =>
  `<div class="scroll"><table class="columns-${head.length}"><thead><tr>${head.map((h) => `<th>${h}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`;

const slug = (method, path) => `${method}-${path}`.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

function operations() {
  const ops = [];
  for (const [path, item] of Object.entries(spec.paths)) {
    for (const method of ["get", "post", "put", "patch", "delete"]) {
      const op = item[method];
      if (!op) continue;
      if (!op.tags?.length) throw new Error(`${method.toUpperCase()} ${path} has no tag in the OpenAPI file`);
      if (!op.summary) throw new Error(`${method.toUpperCase()} ${path} has no summary in the OpenAPI file`);
      // A job's id is described once, under Basics, rather than on every endpoint.
      const params = [...(item.parameters || []), ...(op.parameters || [])]
        .filter((p) => p.$ref !== "#/components/parameters/JobId")
        .map(resolve);
      ops.push({ path, method, op, params });
    }
  }
  return ops;
}

function access(path, op) {
  if (Array.isArray(op.security) && op.security.length === 0) return "No token needed.";
  if (path.startsWith("/v1/agent/")) return "Agent token.";
  return "User token.";
}

function endpoint({ path, method, op, params }) {
  const responses = Object.entries(op.responses || {});
  let html = `<section class="endpoint" id="${slug(method, path)}">
<h3><span class="method">${method.toUpperCase()}</span>${esc(path).replace(/\//g, "/<wbr>")}</h3>
<p>${esc(op.summary)}.${op.description ? " " + esc(op.description) : ""} <span class="meta">${access(path, op)}</span></p>`;
  if (params.length) {
    html += table(["Parameter", "In", "Type", "Notes"], params.map((p) =>
      `<tr><td>${code(p.name)}</td><td>${esc(p.in)}</td><td>${typeText(p.schema)}</td><td>${[
        describe({ ...p.schema, description: p.description }, p.required && p.in !== "path"),
        p.example ? `For example ${code(p.example)}.` : "",
      ].filter(Boolean).join(" ")}</td></tr>`));
  }
  const body = op.requestBody?.content;
  if (body) {
    const [type, media] = Object.entries(body)[0];
    html += `<p>Body: ${type === "application/json" && media.schema ? `JSON, ${typeText(media.schema)}` : "the file's bytes"} (${code(type)}).</p>`;
  }
  html += `<p class="meta">Responses: ${responses.map(([status, r]) => `${code(status)} ${esc(r.description)}`).join("; ")}.</p>`;
  return html + "</section>";
}

function reference() {
  const ops = operations();
  const groups = spec.tags.map((tag) => ({ tag, ops: ops.filter((o) => o.op.tags[0] === tag.name) }));
  const unlisted = ops.filter((o) => !spec.tags.some((t) => t.name === o.op.tags[0]));
  if (unlisted.length) throw new Error(`Tag ${unlisted[0].op.tags[0]} is not in the OpenAPI file's tags list`);

  let html = `<h2 id="endpoints">Endpoints</h2>
<ul class="contents">${groups.map(({ tag, ops }) => `<li><a href="#${tag.name.toLowerCase()}">${esc(tag.name)}</a><ul>${ops
    .map((o) => `<li><a href="#${slug(o.method, o.path)}">${code(`${o.method.toUpperCase()} ${o.path}`)}</a></li>`)
    .join("")}</ul></li>`).join("")}</ul>`;
  for (const { tag, ops } of groups) {
    html += `<h2 id="${tag.name.toLowerCase()}">${esc(tag.name)}</h2>\n<p>${esc(tag.description)}</p>\n`;
    html += ops.map(endpoint).join("\n");
  }
  html += `<h2 id="schemas">Schemas</h2>\n<p>Request bodies, and the parts of responses the OpenAPI file describes.</p>\n`;
  for (const [name, schema] of Object.entries(spec.components.schemas)) {
    html += `<section class="endpoint" id="schema-${name.toLowerCase()}"><h3>${esc(name)}</h3>`;
    if (schema.description) html += `<p>${esc(schema.description)}</p>`;
    html += schema.properties ? table(["Field", "Type", "Notes"], fieldRows(schema)) : `<p>${typeText(schema)}.</p>`;
    html += "</section>\n";
  }
  return html;
}

// ------------------------------------------------------------------- build

rmSync(dist, { recursive: true, force: true });
mkdirSync(join(dist, "openapi"), { recursive: true });
cpSync(join(here, "design"), join(dist, "design"), {
  recursive: true,
  filter: (from) => !/(check\.mjs|design\.lock\.json)$/.test(from),
});
for (const file of ["site.css", "site.js"]) cpSync(join(here, file), join(dist, file));
cpSync(specFile, join(dist, "openapi", "somer-v1.yaml"));

const pages = readdirSync(join(here, "pages")).filter((f) => f.endsWith(".html"));
for (const file of pages) {
  const { meta, body } = frontMatter(readFileSync(join(here, "pages", file), "utf8").replace(/\r\n/g, "\n"), file);
  let html = body.replaceAll("{{version}}", esc(spec.info.version));
  if (file === "api.html") {
    if (!html.includes("<!-- reference -->")) throw new Error("api.html has no <!-- reference --> marker");
    html = html.replace("<!-- reference -->", reference());
  }
  writeFileSync(join(dist, file), frame(file, meta, html));
}
console.log(`Built ${pages.length} pages into site/dist`);
