import { access, mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { isAbsolute, relative, resolve, sep } from "node:path";
import { tmpdir } from "node:os";

const run = promisify(execFile);
const root = resolve(".");
const checkRoot = await mkdtemp(resolve(tmpdir(), "scramjet-pack-check-"));
const consumer = resolve(checkRoot, "consumer");
const tarDir = resolve(checkRoot, "tar");
try {
  const fromRoot = relative(await realpath(root), await realpath(checkRoot));
  if (!fromRoot || (!fromRoot.startsWith(`..${sep}`) && fromRoot !== ".." && !isAbsolute(fromRoot))) {
    throw new Error("Temporary pack check directory must be outside the workspace");
  }
  await mkdir(consumer, { recursive: true });
  await mkdir(tarDir, { recursive: true });

  const pack = async (path) => {
    const { stdout } = await run("npm", ["pack", path, "--pack-destination", tarDir], { cwd: root });
    return resolve(tarDir, stdout.trim().split(/\s+/).at(-1));
  };
  const archive = await pack("./dist");
  const packageJson = {
    name: "scramjet-packed-consumer",
    private: true,
    type: "module",
  };
  await writeFile(resolve(consumer, "package.json"), `${JSON.stringify(packageJson, null, 2)}\n`);

  await run("npm", [
    "install", "--ignore-scripts", "--no-package-lock", "--no-save",
    archive,
  ], { cwd: consumer, stdio: "inherit" });

  try {
    await access(resolve(consumer, "node_modules/rereadable-stream"));
    throw new Error("Packed consumer unexpectedly installed rereadable-stream");
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }

  const nodeFixture = [
    'import assert from "node:assert/strict";',
    'import { realpathSync } from "node:fs";',
    'import { createRequire } from "node:module";',
    'import { isAbsolute, relative, resolve, sep } from "node:path";',
    'import { DataStream } from "scramjet";',
    'const core = createRequire(import.meta.url).resolve("scramjet-core");',
    'const ofca = createRequire(core).resolve("@scramjet/ofca");',
    'const modules = realpathSync(resolve("node_modules"));',
    'for (const entry of [core, ofca]) {',
    '  const path = relative(modules, realpathSync(entry));',
    '  assert.ok(path && path !== ".." && !path.startsWith(`..${sep}`) && !isAbsolute(path), `${entry} resolved outside consumer node_modules`);',
    '}',
    String.raw`assert.match(core, /\/node_modules\/scramjet-core\/lib\/index\.js$/);`,
    String.raw`assert.match(ofca, /\/node_modules\/@scramjet\/ofca\/index\.js$/);`,
    'const resolved = import.meta.resolve("scramjet");',
    'assert.match(resolved, /scramjet[\\/]index\\.js$/);',
    'assert.deepEqual(await DataStream.from([1, 2]).map((value) => value * 2).toArray(), [2, 4]);',
    'await assert.rejects(() => import("scramjet/src/index.ts"));',
  ].join("\n");
  await writeFile(resolve(consumer, "node-consumer.mjs"), `${nodeFixture}\n`);
  await run(process.execPath, ["node-consumer.mjs"], { cwd: consumer, stdio: "inherit" });
  await access(resolve(consumer, "node_modules/scramjet/docs/DataStream.md"));
  const cjsFixture = [
    'const assert = require("node:assert/strict");',
    'const { DataStream } = require("scramjet");',
    'assert.match(require.resolve("scramjet"), /scramjet[\\/]index\\.cjs$/);',
    '(async () => assert.deepEqual(await DataStream.from([1, 2]).map((value) => value + 1).toArray(), [2, 3]))();',
  ].join("\n");
  await writeFile(resolve(consumer, "node-consumer.cjs"), `${cjsFixture}\n`);
  await run(process.execPath, ["node-consumer.cjs"], { cwd: consumer, stdio: "inherit" });

  const bunFixture = [
    'import { DataStream } from "scramjet";',
    'if (!import.meta.resolve("scramjet").endsWith("/src/index.ts")) throw new Error("Bun did not select the TypeScript export");',
    'const values = await DataStream.from([2, 3]).map((value) => value + 1).toArray();',
    'if (values.join(",") !== "3,4") throw new Error("Unexpected packed Bun pipeline result");',
  ].join("\n");
  await writeFile(resolve(consumer, "bun-consumer.ts"), `${bunFixture}\n`);

  try {
    await run("bun", ["run", "bun-consumer.ts"], { cwd: consumer, stdio: "inherit" });
  } catch (error) {
    if (error.code === "ENOENT") console.warn("Bun unavailable; packed Bun consumer validation skipped.");
    else throw error;
  }

  console.log("Packed Node/Bun consumer validation complete.");
} finally {
  await rm(checkRoot, { force: true, recursive: true });
}
