import { readFile } from "node:fs/promises";
import { resolve } from "node:path";

const root = resolve(import.meta.dirname, "..");
const canonical = await readFile(resolve(root, "clients/browser/somer-client.js"), "utf8");
const targetPath = process.argv[2]
  ? resolve(process.cwd(), process.argv[2])
  : resolve(root, "../biolang-website/js/somer-client.js"); // the Workbench's copy, served by biolang.dev
const target = await readFile(targetPath, "utf8");
const withoutBanner = (value) => value
  .replace(/^\/\/[^\r\n]*\r?\n/, "")
  .replace(/\r\n/g, "\n")
  .trimEnd();

if (withoutBanner(canonical) !== withoutBanner(target)) {
  console.error(`Browser client is out of sync: ${targetPath}`);
  process.exitCode = 1;
} else {
  console.log("Browser client copies are synchronized");
}
