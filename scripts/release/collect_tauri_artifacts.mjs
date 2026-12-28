#!/usr/bin/env node
/**
 * Collect, normalize, and SHA-256 hash Tauri 2 desktop installers produced by
 * `cargo tauri build` / `npx @tauri-apps/cli build`.
 *
 * Usage:
 *   node scripts/release/collect_tauri_artifacts.mjs \
 *     --tag v0.1.0 \
 *     --platform windows-x86_64|macos-arm64|macos-x86_64|linux-x86_64 \
 *     --rust-target x86_64-pc-windows-msvc \
 *     [--out-dir dist-desktop]
 */

import { createHash } from "node:crypto";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const PLATFORM_RULES = {
  "windows-x86_64": [
    {
      subdir: "nsis",
      match: (name) => name.toLowerCase().endsWith(".exe"),
      destName: (tag) => `DeepTutor-Ferris-${tag}-windows-x64-setup.exe`,
    },
    {
      subdir: "msi",
      match: (name) => name.toLowerCase().endsWith(".msi"),
      destName: (tag) => `DeepTutor-Ferris-${tag}-windows-x64.msi`,
    },
  ],
  "macos-arm64": [
    {
      subdir: "dmg",
      match: (name) => name.toLowerCase().endsWith(".dmg"),
      destName: (tag) => `DeepTutor-Ferris-${tag}-macos-arm64.dmg`,
    },
  ],
  "macos-x86_64": [
    {
      subdir: "dmg",
      match: (name) => name.toLowerCase().endsWith(".dmg"),
      destName: (tag) => `DeepTutor-Ferris-${tag}-macos-x64.dmg`,
    },
  ],
  "linux-x86_64": [
    {
      subdir: "appimage",
      match: (name) => name.endsWith(".AppImage"),
      destName: (tag) => `DeepTutor-Ferris-${tag}-linux-x64.AppImage`,
    },
    {
      subdir: "deb",
      match: (name) => name.toLowerCase().endsWith(".deb"),
      destName: (tag) => `DeepTutor-Ferris-${tag}-linux-x64.deb`,
    },
  ],
};

function parseArgs(argv) {
  const args = {
    tag: "",
    platform: "",
    rustTarget: "",
    outDir: "dist-desktop",
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--tag") args.tag = argv[++i] ?? "";
    else if (a === "--platform") args.platform = argv[++i] ?? "";
    else if (a === "--rust-target") args.rustTarget = argv[++i] ?? "";
    else if (a === "--out-dir") args.outDir = argv[++i] ?? "dist-desktop";
    else throw new Error(`Unknown argument: ${a}`);
  }
  if (!args.tag) throw new Error("--tag is required (e.g. v0.1.0)");
  if (!PLATFORM_RULES[args.platform]) {
    throw new Error(
      `--platform must be one of: ${Object.keys(PLATFORM_RULES).join(", ")}`,
    );
  }
  return args;
}

function sha256File(filePath) {
  const hash = createHash("sha256");
  hash.update(readFileSync(filePath));
  return hash.digest("hex");
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const repoRoot = path.resolve(
    path.dirname(fileURLToPath(import.meta.url)),
    "..",
    "..",
  );
  const tauriTargetDir = args.rustTarget
    ? path.join(repoRoot, "apps", "desktop-tauri", "target", args.rustTarget, "release", "bundle")
    : path.join(repoRoot, "apps", "desktop-tauri", "target", "release", "bundle");

  if (!existsSync(tauriTargetDir)) {
    throw new Error(`Tauri bundle output directory not found: ${tauriTargetDir}`);
  }

  const outDir = path.resolve(repoRoot, args.outDir);
  rmSync(outDir, { recursive: true, force: true });
  mkdirSync(outDir, { recursive: true });

  const collected = [];
  for (const rule of PLATFORM_RULES[args.platform]) {
    const subPath = path.join(tauriTargetDir, rule.subdir);
    if (!existsSync(subPath)) {
      console.log(`[tauri-collect] Skipping absent bundle folder: ${subPath}`);
      continue;
    }
    const entries = readdirSync(subPath).filter((f) => rule.match(f)).sort();
    if (entries.length === 0) {
      console.log(`[tauri-collect] No matching files in ${subPath}`);
      continue;
    }
    const srcFile = path.join(subPath, entries[0]);
    const destName = rule.destName(args.tag);
    const destFile = path.join(outDir, destName);
    copyFileSync(srcFile, destFile);
    const digest = sha256File(destFile);
    writeFileSync(`${destFile}.sha256`, `${digest}  ${destName}\n`, "utf8");
    console.log(`[tauri-collect] Collected: ${destName} (${digest})`);
    collected.push(destName);
  }

  if (collected.length === 0) {
    throw new Error(
      `No Tauri installer artifacts were collected from ${tauriTargetDir} for ${args.platform}`,
    );
  }
  console.log(`[tauri-collect] Total collected (${args.platform}): ${collected.join(", ")}`);
}

main();
