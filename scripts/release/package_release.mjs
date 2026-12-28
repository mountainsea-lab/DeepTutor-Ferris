#!/usr/bin/env node
/**
 * Cross-platform release packager for DeepTutor-Ferris.
 *
 * Produces a self-contained, zero-dependency release archive containing:
 *   - bin/deeptutor-server(.exe)
 *   - bin/deeptutor(.exe)
 *   - web/ (Next.js standalone server + static + public)
 *   - runtime/node(.exe) (SHA-256 verified portable Node.js 22 LTS binary)
 *   - start-deeptutor.(sh|bat) (+ Start-DeepTutor.command on macOS)
 *   - README.md, LICENSE
 *
 * Usage:
 *   node scripts/release/package_release.mjs \
 *     --tag v0.1.0 \
 *     --platform linux-x86_64|windows-x86_64|macos-arm64|macos-x86_64 \
 *     --rust-target x86_64-unknown-linux-gnu \
 *     [--out-dir dist] \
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
    archiveExt: "tar.gz",
    exeSuffix: "",
    nodeDistArchive: (v) => `node-v${v}-linux-x64.tar.xz`,
    nodeInnerRel: (v) => `node-v${v}-linux-x64/bin/node`,
    isWindows: false,
    isMac: false,
  },
  "windows-x86_64": {
    archiveExt: "zip",
    exeSuffix: ".exe",
    nodeDistArchive: (v) => `node-v${v}-win-x64.zip`,
    nodeInnerRel: (v) => `node-v${v}-win-x64/node.exe`,
    isWindows: true,
    isMac: false,
  },
  "macos-arm64": {
    archiveExt: "tar.gz",
    exeSuffix: "",
    nodeDistArchive: (v) => `node-v${v}-darwin-arm64.tar.gz`,
    nodeInnerRel: (v) => `node-v${v}-darwin-arm64/bin/node`,
    isWindows: false,
    isMac: true,
  },
  "macos-x86_64": {
    archiveExt: "tar.gz",
    exeSuffix: "",
    nodeDistArchive: (v) => `node-v${v}-darwin-x64.tar.gz`,
    nodeInnerRel: (v) => `node-v${v}-darwin-x64/bin/node`,
    isWindows: false,
    isMac: true,
  },
};

function parseArgs(argv) {
  const args = {
    tag: "",
    platform: "",
    rustTarget: "",
    outDir: "dist",
    skipNode: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--tag") args.tag = argv[++i] ?? "";
    else if (a === "--platform") args.platform = argv[++i] ?? "";
    else if (a === "--rust-target") args.rustTarget = argv[++i] ?? "";
    else if (a === "--out-dir") args.outDir = argv[++i] ?? "dist";
    else if (a === "--skip-node") args.skipNode = true;
    else throw new Error(`Unknown argument: ${a}`);
  }
  if (!args.tag) throw new Error("--tag is required (e.g. v0.1.0)");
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
    // Fallback to .NET ZipFile directly (avoids PS5.1 loading PS7 Archive module via PSModulePath).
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

function createZip(parentDir, entryName, archiveDest) {
  const bsdtar = process.platform === "win32" ? windowsBsdtarPath() : null;
  if (bsdtar) {
    runOrThrow(bsdtar, ["-a", "-cf", archiveDest, "-C", parentDir, entryName]);
    return;
  }
  if (process.platform === "win32") {
    const src = path.join(parentDir, entryName).replaceAll("'", "''");
    const dst = archiveDest.replaceAll("'", "''");
    runOrThrow("powershell", [
      "-NoProfile",
      "-Command",
      `Add-Type -AssemblyName System.IO.Compression.FileSystem; [System.IO.Compression.ZipFile]::CreateFromDirectory('${src}', '${dst}', [System.IO.Compression.CompressionLevel]::Optimal, $true)`,
    ]);
    return;
  }
  runOrThrow("zip", ["-rq", archiveDest, entryName], { cwd: parentDir });
}

function sha256File(filePath) {
  const hash = createHash("sha256");
  hash.update(readFileSync(filePath));
  return hash.digest("hex");
}

async function downloadFile(url, destPath) {
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`Failed to download ${url}: HTTP ${res.status}`);
  }
  const buf = Buffer.from(await res.arrayBuffer());
  writeFileSync(destPath, buf);
}

async function bundlePortableNode(spec, runtimeDir, tmpDir) {
  const archiveName = spec.nodeDistArchive(NODE_LTS_VERSION);
  const baseUrl = `https://nodejs.org/dist/v${NODE_LTS_VERSION}`;
  const sumsPath = path.join(tmpDir, "SHASUMS256.txt");
  const archivePath = path.join(tmpDir, archiveName);

  console.log(`[package] Fetching Node.js v${NODE_LTS_VERSION} (${archiveName})...`);
  await downloadFile(`${baseUrl}/SHASUMS256.txt`, sumsPath);
  await downloadFile(`${baseUrl}/${archiveName}`, archivePath);

  const sumsText = readFileSync(sumsPath, "utf8");
  const expectedLine = sumsText
    .split(/\r?\n/)
    .find((line) => line.trim().endsWith(`  ${archiveName}`));
  if (!expectedLine) {
    throw new Error(`Could not find SHA-256 entry for ${archiveName} in SHASUMS256.txt`);
  }
  const expectedSha = expectedLine.trim().split(/\s+/)[0].toLowerCase();
  const actualSha = sha256File(archivePath).toLowerCase();
  if (actualSha !== expectedSha) {
    throw new Error(
      `SHA-256 mismatch for ${archiveName}: expected ${expectedSha}, got ${actualSha}`,
    );
  }
  console.log(`[package] Verified Node.js SHA-256: ${actualSha}`);

  const extractDir = path.join(tmpDir, "node-extract");
  mkdirSync(extractDir, { recursive: true });
  if (archiveName.endsWith(".zip")) {
    extractZip(archivePath, extractDir);
  } else {
    runOrThrow("tar", ["-xf", archivePath, "-C", extractDir]);
  }

  const innerNode = path.join(extractDir, spec.nodeInnerRel(NODE_LTS_VERSION));
  if (!existsSync(innerNode)) {
    throw new Error(`Extracted Node.js binary not found at ${innerNode}`);
  }
  mkdirSync(runtimeDir, { recursive: true });
  const destNode = path.join(runtimeDir, `node${spec.exeSuffix}`);
  copyFileSync(innerNode, destNode);
  if (!spec.isWindows) {
    chmodSync(destNode, 0o755);
  }
}

function writeNormalizedText(srcPath, destPath, crlf, executable = false) {
  const raw = readFileSync(srcPath, "utf8");
  const normalized = crlf
    ? raw.replace(/\r?\n/g, "\r\n")
    : raw.replace(/\r\n/g, "\n");
  writeFileSync(destPath, normalized, "utf8");
  if (executable) {
    chmodSync(destPath, 0o755);
  }
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const spec = PLATFORM_SPECS[args.platform];
  const repoRoot = path.resolve(
    path.dirname(fileURLToPath(import.meta.url)),
    "..",
    "..",
  );

  const releaseBinDir = args.rustTarget
    ? path.join(repoRoot, "target", args.rustTarget, "release")
    : path.join(repoRoot, "target", "release");
  const serverBin = path.join(releaseBinDir, `deeptutor-server${spec.exeSuffix}`);
  const cliBin = path.join(releaseBinDir, `deeptutor${spec.exeSuffix}`);
  const webStandaloneDir = path.join(repoRoot, "web", ".next", "standalone");

  for (const required of [serverBin, cliBin]) {
    if (!existsSync(required)) {
      throw new Error(`Required release binary missing: ${required}`);
    }
  }
  if (!existsSync(path.join(webStandaloneDir, "server.js"))) {
    throw new Error(
      `Next.js standalone bundle missing at ${webStandaloneDir}. Run 'npm run build' in web/ first.`,
    );
  }

  const outDir = path.resolve(repoRoot, args.outDir);
  const bundleName = `deeptutor-ferris-${args.tag}-${args.platform}`;
  const tmpDir = path.join(outDir, `_tmp_${args.platform}`);
  const stageRoot = path.join(tmpDir, bundleName);

  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(path.join(stageRoot, "bin"), { recursive: true });
  mkdirSync(outDir, { recursive: true });

  // 1. Copy native Rust binaries
  const destServer = path.join(stageRoot, "bin", `deeptutor-server${spec.exeSuffix}`);
  const destCli = path.join(stageRoot, "bin", `deeptutor${spec.exeSuffix}`);
  copyFileSync(serverBin, destServer);
  copyFileSync(cliBin, destCli);
  if (!spec.isWindows) {
    chmodSync(destServer, 0o755);
    chmodSync(destCli, 0o755);
  }

  // 2. Copy pre-built Next.js standalone Web UI
  console.log(`[package] Copying Next.js standalone bundle from ${webStandaloneDir}...`);
  cpSync(webStandaloneDir, path.join(stageRoot, "web"), { recursive: true });

  // 3. Bundle portable Node.js 22 LTS runtime (single binary)
  if (!args.skipNode) {
    await bundlePortableNode(spec, path.join(stageRoot, "runtime"), tmpDir);
  }

  // 4. Copy platform launchers & docs with strict OS line endings
  const releaseScriptsDir = path.join(repoRoot, "scripts", "release");
  if (spec.isWindows) {
    writeNormalizedText(
      path.join(releaseScriptsDir, "start-deeptutor.bat"),
      path.join(stageRoot, "start-deeptutor.bat"),
      true,
      false,
    );
  } else {
    writeNormalizedText(
      path.join(releaseScriptsDir, "start-deeptutor.sh"),
      path.join(stageRoot, "start-deeptutor.sh"),
      false,
      true,
    );
    if (spec.isMac) {
      writeNormalizedText(
        path.join(releaseScriptsDir, "Start-DeepTutor.command"),
        path.join(stageRoot, "Start-DeepTutor.command"),
        false,
        true,
      );
    }
  }
  writeNormalizedText(
    path.join(releaseScriptsDir, "README-RELEASE.md"),
    path.join(stageRoot, "README.md"),
    spec.isWindows,
    false,
  );
  const licensePath = path.join(repoRoot, "LICENSE");
  if (existsSync(licensePath)) {
    copyFileSync(licensePath, path.join(stageRoot, "LICENSE"));
  }

  // 5. Pack final archive
  const archiveFile = `${bundleName}.${spec.archiveExt}`;
  const archiveDest = path.join(outDir, archiveFile);
  rmSync(archiveDest, { force: true });

  console.log(`[package] Creating ${archiveFile}...`);
  if (spec.archiveExt === "zip") {
    createZip(tmpDir, bundleName, archiveDest);
  } else {
    runOrThrow("tar", ["-czf", archiveDest, "-C", tmpDir, bundleName]);
  }

  // 6. Write per-archive SHA-256 checksum
  const digest = sha256File(archiveDest);
  writeFileSync(`${archiveDest}.sha256`, `${digest}  ${archiveFile}\n`, "utf8");
  console.log(`[package] Done: ${archiveDest}`);
  console.log(`[package] SHA-256: ${digest}`);

  rmSync(tmpDir, { recursive: true, force: true });
}

main().catch((err) => {
  console.error("[package] ERROR:", err);
  process.exit(1);
});
