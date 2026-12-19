#!/usr/bin/env node
/**
 * 校验 Zrouter 版本一致性与公开构建门禁：
 * 1. package.json / package-lock.json (根项目条目) / Cargo.toml / Cargo.lock (zrouter 条目) / tauri.conf.json 版本必须完全一致；
 * 2. productName 保持 "Zrouter"，identifier 保持 "com.zrouter.desktop"；
 * 3. 检查受保护的私人立绘素材未被纳入 Git 追踪（防止公开发布泄露）。
 */
const fs = require("node:fs");
const path = require("node:path");
const { execSync } = require("node:child_process");

const root = path.resolve(__dirname, "..");

function readJson(rel) {
  return JSON.parse(fs.readFileSync(path.join(root, rel), "utf8"));
}

function readText(rel) {
  return fs.readFileSync(path.join(root, rel), "utf8");
}

const pkg = readJson("package.json");
const pkgLock = readJson("package-lock.json");
const tauriConf = readJson("src-tauri/tauri.conf.json");
const cargoToml = readText("src-tauri/Cargo.toml");
const cargoLock = readText("src-tauri/Cargo.lock");

const cargoTomlMatch = cargoToml.match(/^\[package\][\s\S]*?^version\s*=\s*"([^"]+)"/m);
if (!cargoTomlMatch) {
  console.error("ERROR: 无法从 src-tauri/Cargo.toml 解析 [package] version");
  process.exit(1);
}

const cargoLockMatch = cargoLock.match(
  /\[\[package\]\]\s*\nname\s*=\s*"zrouter"\s*\nversion\s*=\s*"([^"]+)"/m
);
if (!cargoLockMatch) {
  console.error('ERROR: 无法从 src-tauri/Cargo.lock 解析 name = "zrouter" 的 version');
  process.exit(1);
}

const versions = {
  "package.json": pkg.version,
  "package-lock.json (root)": pkgLock.version,
  'package-lock.json (packages[""])': pkgLock.packages?.[""]?.version,
  "src-tauri/Cargo.toml": cargoTomlMatch[1],
  "src-tauri/Cargo.lock (zrouter)": cargoLockMatch[1],
  "src-tauri/tauri.conf.json": tauriConf.version,
};

const unique = new Set(Object.values(versions));
if (unique.size !== 1 || !pkg.version) {
  console.error("ERROR: 版本号不一致，请先同步全部清单与锁文件：");
  for (const [file, ver] of Object.entries(versions)) {
    console.error(`  - ${file}: ${ver}`);
  }
  process.exit(1);
}

if (tauriConf.productName !== "Zrouter") {
  console.error(`ERROR: productName 必须为 "Zrouter"，当前为 "${tauriConf.productName}"`);
  process.exit(1);
}
if (tauriConf.identifier !== "com.zrouter.desktop") {
  console.error(`ERROR: identifier 必须为 "com.zrouter.desktop"，当前为 "${tauriConf.identifier}"`);
  process.exit(1);
}

if (fs.existsSync(path.join(root, ".git"))) {
  const privateAssets = [
    "ui/mascot.jpg",
    "ui/mascot-mask.png",
    "ui/mascot-night.jpg",
    "ui/mascot-night-mask.png",
  ];
  for (const asset of privateAssets) {
    try {
      const tracked = execSync(`git ls-files -- "${asset}"`, {
        cwd: root,
        encoding: "utf8",
      }).trim();
      if (tracked) {
        console.error(`ERROR: 私人素材 ${asset} 不得被 Git 追踪！`);
        process.exit(1);
      }
    } catch {
      // ignore if git unavailable in clean source export
    }
  }
}

console.log(
  `OK: Zrouter v${pkg.version} 版本一致性校验通过（productName=${tauriConf.productName}, identifier=${tauriConf.identifier}）。`
);
