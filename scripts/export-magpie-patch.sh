#!/usr/bin/env bash
# Export the Magpie bridge changes as a replayable patch for future upstream
# 叠号 releases. Run from repo root; writes patches/magpie-bridge.patch.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p patches
# intent-to-add so new files appear in the diff
git add -N \
  src-tauri/src/magpie_bridge.rs \
  src-tauri/src/session_manager/magpie.rs \
  src-tauri/tauri.magpie-portable.conf.json \
  scripts/fetch-ffmpeg.mjs \
  scripts/build-magpie-portable.ps1 \
  scripts/export-magpie-patch.sh \
  docs/magpie-bridge-patch.md \
  .github/workflows/magpie-portable.yml
git diff -- . ':(exclude)patches/magpie-bridge.patch' > patches/magpie-bridge.patch
echo "wrote patches/magpie-bridge.patch ($(wc -c < patches/magpie-bridge.patch) bytes)"
echo "replay on fresh upstream: git apply patches/magpie-bridge.patch"
