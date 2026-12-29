// Fetch a static ffmpeg sidecar into src-tauri/binaries/ (same pattern as
// fetch-sing-box.mjs) so the installer / portable build ships ffmpeg and the
// user never installs anything. Windows: gyan.dev essentials build.
// macOS: @ffmpeg-installer npm packages (registry.npmjs.org, reliable CDN). Usage: node scripts/fetch-ffmpeg.mjs [--targets a,b]
import { chmodSync, existsSync, mkdirSync, readdirSync, renameSync, rmSync, statSync, writeFileSync, copyFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { join, resolve } from "node:path";

const TARGET_ASSETS = {
  "x86_64-pc-windows-msvc": {
    url: "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip",
    binName: "ffmpeg.exe",
    outName: "ffmpeg-x86_64-pc-windows-msvc.exe",
  },
  "aarch64-apple-darwin": {
    url: "https://registry.npmjs.org/@ffmpeg-installer/darwin-arm64/-/darwin-arm64-4.1.5.tgz",
    binName: "ffmpeg",
    outName: "ffmpeg-aarch64-apple-darwin",
  },
  "x86_64-apple-darwin": {
    url: "https://registry.npmjs.org/@ffmpeg-installer/darwin-x64/-/darwin-x64-4.1.0.tgz",
    binName: "ffmpeg",
    outName: "ffmpeg-x86_64-apple-darwin",
  },
};

function defaultHostTargets() {
  if (process.platform === "darwin") {
    return process.arch === "arm64" ? ["aarch64-apple-darwin"] : ["x86_64-apple-darwin"];
  }
  if (process.platform === "win32") return ["x86_64-pc-windows-msvc"];
  return [];
}

function findFile(dir, name) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      const hit = findFile(full, name);
      if (hit) return hit;
    } else if (entry.name === name) return full;
  }
  return null;
}

async function fetchForTarget(target, binDir) {
  const spec = TARGET_ASSETS[target];
  if (!spec) throw new Error(`Unsupported ffmpeg target triple: ${target}`);
  const destPath = join(binDir, spec.outName);
  if (existsSync(destPath) && statSync(destPath).size > 1024 * 1024) {
    console.log(`[ffmpeg] already present: ${destPath}`);
    return;
  }
  console.log(`[ffmpeg] downloading ${spec.url}`);
  const resp = await fetch(spec.url, { redirect: "follow" });
  if (!resp.ok) throw new Error(`Failed to download ${spec.url}: HTTP ${resp.status}`);
  const bytes = Buffer.from(await resp.arrayBuffer());
  const tmpDir = join(binDir, `.tmp-ffmpeg-${target}`);
  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(tmpDir, { recursive: true });
  const archivePath = join(tmpDir, spec.url.endsWith(".tgz") ? "ffmpeg.tgz" : "ffmpeg.zip");
  writeFileSync(archivePath, bytes);
  try {
    if (process.platform === "win32") {
      execFileSync("powershell", ["-NoProfile", "-Command",
        `Add-Type -AssemblyName System.IO.Compression.FileSystem; [System.IO.Compression.ZipFile]::ExtractToDirectory('${archivePath.replaceAll("'", "''")}', '${tmpDir.replaceAll("'", "''")}')`],
        { stdio: "inherit" });
    } else if (archivePath.endsWith(".tgz")) {
      execFileSync("tar", ["-xzf", archivePath, "-C", tmpDir], { stdio: "inherit" });
    } else {
      execFileSync("unzip", ["-oq", archivePath, "-d", tmpDir], { stdio: "inherit" });
    }
    const extracted = findFile(tmpDir, spec.binName);
    if (!extracted) throw new Error(`Expected ${spec.binName} not found in archive`);
    const staging = `${destPath}.tmp-${process.pid}`;
    copyFileSync(extracted, staging);
    if (process.platform !== "win32") chmodSync(staging, 0o755);
    renameSync(staging, destPath);
    console.log(`[ffmpeg] ready: ${destPath}`);
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

async function main() {
  const idx = process.argv.indexOf("--targets");
  const targets = idx >= 0 && process.argv[idx + 1]
    ? process.argv[idx + 1].split(",").map((s) => s.trim()).filter(Boolean)
    : defaultHostTargets();
  if (targets.length === 0) { console.log("[ffmpeg] no targets for this host, skipping"); return; }
  const binDir = resolve("src-tauri/binaries");
  mkdirSync(binDir, { recursive: true });
  for (const target of targets) await fetchForTarget(target, binDir);
  // Universal macOS sidecar, mirroring fetch-sing-box.mjs.
  if (process.platform === "darwin") {
    const arm = join(binDir, "ffmpeg-aarch64-apple-darwin");
    const x64 = join(binDir, "ffmpeg-x86_64-apple-darwin");
    if (existsSync(arm) && existsSync(x64)) {
      const universal = join(binDir, "ffmpeg-universal-apple-darwin");
      const tmp = `${universal}.tmp-${process.pid}`;
      execFileSync("lipo", ["-create", "-output", tmp, arm, x64], { stdio: "inherit" });
      chmodSync(tmp, 0o755);
      renameSync(tmp, universal);
      console.log(`[ffmpeg] ready: ${universal}`);
    }
  }
}

main().catch((err) => { console.error(err); process.exit(1); });
