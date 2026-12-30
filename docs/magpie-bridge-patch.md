# Magpie 桥补丁重放说明（上游叠号更新时）

当前底座：上游叠号 v0.10.0（b14b3c9）。v0.10 设置页重构后，Magpie 区位于「设置 → MCP」页顶部；插件系统为平台适配器，运行时在官方私有扩展，桥仍为便携版。

桥是独立模块，对上游侵入只有小挂钩。上游发新版时：

1. 拉新源码到新目录（不要动主人电脑上的原版安装）。
2. 在新源码根目录执行 `git apply patches/magpie-bridge.patch`
   （补丁由 `scripts/export-magpie-patch.sh` 从当前工作树导出，含新文件）。
   若有冲突，优先保留上游改动，只把下面挂钩重新接上：
   - `src-tauri/src/magpie_bridge.rs`、`src-tauri/src/session_manager/magpie.rs`（整文件拷入）
   - `lib.rs`：模块注册 + `get_magpie_bridge_status` / `update_magpie_bridge` / `set_account_magpie_pool` 命令注册
   - `session_manager/mod.rs`：`mod magpie`、运行时字段与启动同步
   - `storage.rs`：`MagpieBridgeConfig` / `MagpieBridgeStatus`、账号镜像字段（serde default）、`magpie-muse` topic 截断豁免
   - `src/main.ts` / `src/types.ts`：设置页 Magpie 区
   - `tauri.desktop.conf.json` / `tauri.magpie-portable.conf.json`：ffmpeg sidecar、便携版产品名（identifier 不变）
   - `scripts/fetch-ffmpeg.mjs`、`scripts/build-magpie-portable.ps1`、`.github/workflows/magpie-portable.yml`
3. `cargo check`（src-tauri）+ `npm run build` 过一遍。
4. Windows 上跑 `scripts/build-magpie-portable.ps1` 重新打包便携版 zip，
   或在 GitHub 手动触发 `Build Magpie portable (Windows)` workflow 拿 artifact。
5. 主人只需解压新便携版覆盖旧便携文件夹（原版安装始终不动）；
   号池勾选/桥配置在 app data 的 `magpie-bridge-config.json`，不会丢。

兼容契约：health 回 `apiVersion:1` + `capabilities`，字段只增不删；
配对文件 `magpie-bridge.json` 带 `schema:1`。插件与桥各自更新都不应断。
若上游大改数据格式，先更新便携版再打开，避免旧便携版写坏新格式
（设置页显示桥版本与叠号版本供核对）。
