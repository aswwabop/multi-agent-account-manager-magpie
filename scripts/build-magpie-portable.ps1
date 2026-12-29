# Build the portable Magpie-bridge edition on Windows.
# Same identifier (com.ldjx.accountmanager) => shares the original app data
# (accounts/groups/topics, no re-login), but program files live in their own
# folder with their own exe name; the original install is never touched.
# NOTE: single-instance means the original and the portable build cannot run
# at the same time - close one before opening the other.
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

npm ci
node scripts/fetch-sing-box.mjs --targets x86_64-pc-windows-msvc
node scripts/fetch-ffmpeg.mjs --targets x86_64-pc-windows-msvc
npm run tauri -- build --target x86_64-pc-windows-msvc --no-bundle --config src-tauri/tauri.magpie-portable.conf.json --ci

$rel = "src-tauri/target/x86_64-pc-windows-msvc/release"
$out = "magpie-bridge-payload"
if (Test-Path $out) { Remove-Item $out -Recurse -Force }
New-Item -ItemType Directory $out | Out-Null
Copy-Item "$rel/叠号-Magpie桥版.exe" "$out/叠号-Magpie桥版.exe"
foreach ($sidecar in @("sing-box.exe", "ffmpeg.exe")) {
  if (Test-Path "$rel/$sidecar") { Copy-Item "$rel/$sidecar" "$out/$sidecar" }
}
Compress-Archive -Path "$out/*" -DestinationPath "magpie-bridge-payload.zip" -Force
Write-Host "Done: 叠号-Magpie桥版-便携版.zip (unzip anywhere, close original 叠号 first, then run 叠号-Magpie桥版.exe)"
