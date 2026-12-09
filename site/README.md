# The SOMER website

The source of somer.biolang.dev: what SOMER is, how to run and configure it,
its security model, and its API.

```sh
cd site
npm ci
npm run check        # build into site/dist, then check it
npm run check:live   # also run the API examples against a real server
```

`check:live` needs `cargo build -p somer-server` first, and bash, curl, jq and
BioLang's `bl` (on the PATH, or in `SOMER_BIOLANG_BIN`).

## How it is put together

- `pages/` holds one HTML file per page. Each starts with a comment giving its
  title and description; `build.mjs` wraps it in the shared header and footer.
- The API reference is generated from `../openapi/somer-v1.yaml`, so it changes
  when the contract does. Every operation there needs a tag and a summary.
- `design/` is a copy of the shared BioLang design (colours, type, the light
  and dark switch), made by `biolang-website/design/sync.mjs`. Do not edit it
  here: change it in biolang-website and sync it again. `design/check.mjs`
  fails if the copy was edited.

## What the checks hold the site to

`check.mjs`:

- every link and `#anchor` between pages resolves;
- every route the server serves is in the OpenAPI file with the same methods,
  and the file has no route the server does not serve;
- every setting the server and agent read is on the Configuration page, and
  every `SOMER_` setting a page names is one the code reads;
- the shared design copy is intact, and the colours used meet WCAG AA in light
  and dark mode.

`check-examples.mjs` starts a development-mode server and runs every
`<pre class="example">` block on the API page, in order, in one bash session.
Each must succeed, and print its `data-expect` text when it has one.

## Publishing

Cloudflare Pages, as for biolang.dev:

- build command: `cd site && npm ci && npm run build`
- output directory: `site/dist`
- custom domain: `somer.biolang.dev`

`404.html` is served for missing addresses; its links start from the site root
for that reason.
