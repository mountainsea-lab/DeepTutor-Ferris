#!/usr/bin/env node
/**
 * Prepare bundled resources for `apps/desktop-tauri`:
 *   1. Copies `web/.next/standalone` into `apps/desktop-tauri/resources/web/`
 *   2. Downloads & SHA-256-verifies portable Node.js 22 LTS into `apps/desktop-tauri/resources/runtime/node(.exe)`
 *   3. Optionally updates version in `apps/desktop-tauri/tauri.conf.json` to match release tag
 *
 * Usage:
 *   node scripts/release/prepare_tauri_resources.mjs \
 *     --platform linux-x86_64|windows-x86_64|macos-arm64|macos-x86_64 \
 *     [--version 0.1.0] \
 *     [--skip-node]
 */

import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  copyFileSync,
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const NODE_LTS_VERSION = process.env.DEEPTUTOR_BUNDLE_NODE_VERSION || "22.14.0";

const PLATFORM_SPECS = {
  "linux-x86_64": {
    exeSuffix: "",
    nodeDistArchive: (v) => `node-v${v}-linux-x64.tar.xz`,
    nodeInnerRel: (v) => `node-v${v}-linux-x64/bin/node`,
    isWindows: false,
  },
  "windows-x86_64": {
    exeSuffix: ".exe",
    nodeDistArchive: (v) => `node-v${v}-win-x64.zip`,
    nodeInnerRel: (v) => `node-v${v}-win-x64/node.exe`,
    isWindows: true,
  },
  "macos-arm64": {
    exeSuffix: "",
    nodeDistArchive: (v) => `node-v${v}-darwin-arm64.tar.gz`,
    nodeInnerRel: (v) => `node-v${v}-darwin-arm64/bin/node`,
    isWindows: false,
  },
  "macos-x86_64": {
    exeSuffix: "",
    nodeDistArchive: (v) => `node-v${v}-darwin-x64.tar.gz`,
    nodeInnerRel: (v) => `node-v${v}-darwin-x64/bin/node`,
    isWindows: false,
  },
};

function parseArgs(argv) {
  const args = { platform: "", version: "", skipNode: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--platform") args.platform = argv[++i] ?? "";
    else if (a === "--version") args.version = argv[++i] ?? "";
    else if (a === "--skip-node") args.skipNode = true;
    else throw new Error(`Unknown argument: ${a}`);
  }
  if (!PLATFORM_SPECS[args.platform]) {
    throw new Error(
      `--platform must be one of: ${Object.keys(PLATFORM_SPECS).join(", ")}`,
    );
  }
  return args;
}

function runOrThrow(cmd, args, opts = {}) {
  const res = spawnSync(cmd, args, { stdio: "inherit", ...opts });
  if (res.error) throw res.error;
  if (res.status !== 0) {
    throw new Error(`Command failed (${res.status}): ${cmd} ${args.join(" ")}`);
  }
}

function windowsBsdtarPath() {
  const sysRoot = process.env.SystemRoot || "C:\\Windows";
  const candidate = path.join(sysRoot, "System32", "tar.exe");
  return existsSync(candidate) ? candidate : null;
}

function extractZip(archivePath, extractDir) {
  const bsdtar = process.platform === "win32" ? windowsBsdtarPath() : null;
  if (bsdtar) {
    runOrThrow(bsdtar, ["-xf", archivePath, "-C", extractDir]);
    return;
  }
  if (process.platform === "win32") {
    const src = archivePath.replaceAll("'", "''");
    const dst = extractDir.replaceAll("'", "''");
    runOrThrow("powershell", [
      "-NoProfile",
      "-Command",
      `Add-Type -AssemblyName System.IO.Compression.FileSystem; [System.IO.Compression.ZipFile]::ExtractToDirectory('${src}', '${dst}')`,
    ]);
    return;
  }
  runOrThrow("unzip", ["-q", "-o", archivePath, "-d", extractDir]);
}

function sha256File(filePath) {
  const hash = createHash("sha256");
  hash.update(readFileSync(filePath));
  return hash.digest("hex");
}

async function downloadFile(url, destPath) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Download failed (${res.status}): ${url}`);
  writeFileSync(destPath, Buffer.from(await res.arrayBuffer()));
}

async function bundlePortableNode(spec, runtimeDir, tmpDir) {
  const archiveName = spec.nodeDistArchive(NODE_LTS_VERSION);
  const baseUrl = `https://nodejs.org/dist/v${NODE_LTS_VERSION}`;
  const sumsPath = path.join(tmpDir, "SHASUMS256.txt");
  const archivePath = path.join(tmpDir, archiveName);

  console.log(`[tauri-prep] Fetching Node.js v${NODE_LTS_VERSION} (${archiveName})...`);
  await downloadFile(`${baseUrl}/SHASUMS256.txt`, sumsPath);
  await downloadFile(`${baseUrl}/${archiveName}`, archivePath);

  const sumsText = readFileSync(sumsPath, "utf8");
  const expectedLine = sumsText
    .split(/\r?\n/)
    .find((line) => line.trim().endsWith(`  ${archiveName}`));
  if (!expectedLine) {
    throw new Error(`Missing SHA-256 entry for ${archiveName}`);
  }
  const expectedSha = expectedLine.trim().split(/\s+/)[0].toLowerCase();
  const actualSha = sha256File(archivePath).toLowerCase();
  if (actualSha !== expectedSha) {
    throw new Error(`SHA-256 mismatch: expected ${expectedSha}, got ${actualSha}`);
  }

  const extractDir = path.join(tmpDir, "extract");
  mkdirSync(extractDir, { recursive: true });
  if (archiveName.endsWith(".zip")) {
    extractZip(archivePath, extractDir);
  } else {
    runOrThrow("tar", ["-xf", archivePath, "-C", extractDir]);
  }

  const innerNode = path.join(extractDir, spec.nodeInnerRel(NODE_LTS_VERSION));
  if (!existsSync(innerNode)) {
    throw new Error(`Node binary not found in archive: ${innerNode}`);
  }
  rmSync(runtimeDir, { recursive: true, force: true });
  mkdirSync(runtimeDir, { recursive: true });
  const destNode = path.join(runtimeDir, `node${spec.exeSuffix}`);
  copyFileSync(innerNode, destNode);
  if (!spec.isWindows) chmodSync(destNode, 0o755);
  console.log(`[tauri-prep] Bundled Node.js binary: ${destNode}`);
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const spec = PLATFORM_SPECS[args.platform];
  const repoRoot = path.resolve(
    path.dirname(fileURLToPath(import.meta.url)),
    "..",
    "..",
  );
  const tauriRoot = path.join(repoRoot, "apps", "desktop-tauri");
  const webStandalone = path.join(repoRoot, "web", ".next", "standalone");
  const resWeb = path.join(tauriRoot, "resources", "web");
  const resRuntime = path.join(tauriRoot, "resources", "runtime");
  const tmpDir = path.join(repoRoot, "dist", `_tmp_tauri_node_${args.platform}`);

  if (!existsSync(path.join(webStandalone, "server.js"))) {
    throw new Error(
      `Missing ${webStandalone}/server.js. Build web/ standalone first with placeholder env vars.`,
    );
  }

  console.log(`[tauri-prep] Copying ${webStandalone} -> ${resWeb}...`);
  rmSync(resWeb, { recursive: true, force: true });
  mkdirSync(path.dirname(resWeb), { recursive: true });
  cpSync(webStandalone, resWeb, { recursive: true });

  if (!args.skipNode) {
    rmSync(tmpDir, { recursive: true, force: true });
    mkdirSync(tmpDir, { recursive: true });
    try {
      await bundlePortableNode(spec, resRuntime, tmpDir);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  }

  if (args.version) {
    const cleanVer = args.version.trim().replace(/^v/i, "");
    const confPath = path.join(tauriRoot, "tauri.conf.json");
    const conf = JSON.parse(readFileSync(confPath, "utf8"));
    conf.version = cleanVer;
    writeFileSync(confPath, JSON.stringify(conf, null, 2) + "\n", "utf8");
    console.log(`[tauri-prep] Updated tauri.conf.json version -> ${cleanVer}`);
  }
}

main().catch((err) => {
  console.error("[tauri-prep] ERROR:", err);
  process.exit(1);
});
