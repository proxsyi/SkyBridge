#!/usr/bin/env bash
# Package self-contained `SkyBridge.app` (including bundled `sky-bridge` daemon,
# `sky_bridge_route.sh` one-click bootstrap script, and `AppIcon.icns`) into a drag-to-install macOS `.dmg`.
#
# Usage:
#   ./scripts/package_dmg.sh
#   SKY_BRIDGE_SIGN_IDENTITY="Developer ID Application: ..." ./scripts/package_dmg.sh
#   SKY_BRIDGE_SIGN_IDENTITY="Developer ID Application: ..." SKY_BRIDGE_NOTARY_PROFILE="AC_PROFILE" ./scripts/package_dmg.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
VERSION="${SKY_BRIDGE_VERSION:-0.1.0}"
ARCH="$(uname -m)"
APP_NAME="SkyBridge.app"
APP_BUNDLE="$REPO_ROOT/target/$APP_NAME"
DMG_OUT="${SKY_BRIDGE_DMG_OUT:-$REPO_ROOT/target/SkyBridge-${VERSION}-${ARCH}.dmg}"
VOL_NAME="SkyBridge"

echo "=== [1/4] Building release sky-bridge (MACOSX_DEPLOYMENT_TARGET=14.0) ==="
(cd "$REPO_ROOT" && MACOSX_DEPLOYMENT_TARGET=14.0 cargo build --release -p sky-bridge)

echo "=== [2/4] Assembling self-contained '$APP_NAME' ==="
chmod +x "$REPO_ROOT/apps/SkyBridgeMenuBar/build_app.sh"
SKY_BRIDGE_VERSION="$VERSION" \
SKY_BRIDGE_MENUBAR_OUT="$APP_BUNDLE" \
SKY_BRIDGE_BIN="$REPO_ROOT/target/release/sky-bridge" \
  "$REPO_ROOT/apps/SkyBridgeMenuBar/build_app.sh"

# Verify bundle completeness
for req in \
  "$APP_BUNDLE/Contents/Info.plist" \
  "$APP_BUNDLE/Contents/MacOS/SkyBridgeMenuBar" \
  "$APP_BUNDLE/Contents/Helpers/sky-bridge" \
  "$APP_BUNDLE/Contents/Resources/sky_bridge_route.sh" \
  "$APP_BUNDLE/Contents/Resources/AppIcon.icns"; do
  if [[ ! -e "$req" ]]; then
    echo "Error: missing required bundle file: $req" >&2
    exit 1
  fi
done

echo "=== [3/4] Staging DMG volume & creating compressed UDZO image ==="
STAGE_DIR="$(mktemp -d /tmp/sky_bridge_dmg_stage.XXXXXX)"
trap 'rm -rf "$STAGE_DIR"' EXIT

cp -R "$APP_BUNDLE" "$STAGE_DIR/$APP_NAME"
ln -s /Applications "$STAGE_DIR/Applications"

cat >"$STAGE_DIR/安装与使用说明.txt" <<'EOF'
SkyBridge 安装与使用指南
============================

1. 拖拽安装
   将「SkyBridge.app」拖入右侧的「Applications（应用程序）」文件夹即可。

2. 首次启动与一键初始化（仅需一次）
   - 在「应用程序」中打开 SkyBridge（顶部状态栏会出现 Bridge 图标，并自动拉起内置守护进程）。
   - 点击状态栏图标，在弹窗顶部点击「一键初始化本地分流与根证书…」并完成一次系统密码 / Touch ID 授权。
   - 初始化会自动完成：
     * 生成并信任本机根证书（仅针对目标桌面端进程，零影响其他应用）
     * 安装按需路由守护（Route Watchdog LaunchDaemon）：仅在开启自定义模式且 Bridge 存活时挂载 lo0 :443 -> :8443 与 hosts；关闭开关、退出 App、崩溃或重启时自动清理还原，绝不留死路由
     * 建议在菜单栏右下角「⋯」菜单中开启「登录时自动启动」

3. 连接自研 / 远端 Agent Server 与官方一键切换
   - 本安装包不包含 Agent Server，请先自行部署并启动。
   - 在状态栏填入您的 Server 地址（`http://` 或 `https://`，标准 `HTTP + WebRTC` 协议），打开主开关即可切换至自定义后端。
   - 关闭主开关即可一键切回「官方直连」（全程 0 次密码弹窗，SQLite 状态库自动隔离）。
   - 点击「历史轨迹检视器」（⌘H）可逐帧回放视觉动作落点、时间轴与模型请求。

4. 一键卸载
   - 点击菜单栏右下角「⋯」→「彻底卸载（含移除本地根证书）…」，再将 App 移至废纸篓即可完整还原系统配置。
EOF

rm -f "$DMG_OUT"
HDIUTIL_OK=0
for attempt in 1 2 3; do
  if /usr/bin/hdiutil create \
    -volname "$VOL_NAME" \
    -srcfolder "$STAGE_DIR" \
    -ov \
    -format UDZO \
    -imagekey zlib-level=9 \
    "$DMG_OUT"; then
    HDIUTIL_OK=1
    break
  fi
  echo "hdiutil create failed on attempt ${attempt}; retrying in 3s..." >&2
  sleep 3
done
if [[ "$HDIUTIL_OK" != "1" ]]; then
  echo "Error: hdiutil create failed after 3 attempts" >&2
  exit 1
fi

echo "=== [4/4] Optional signing / notarization & verification ==="
if [[ -n "${SKY_BRIDGE_SIGN_IDENTITY:-}" ]]; then
  /usr/bin/codesign --force --timestamp --sign "$SKY_BRIDGE_SIGN_IDENTITY" "$DMG_OUT"
  if [[ -n "${SKY_BRIDGE_NOTARY_PROFILE:-}" ]]; then
    echo "Submitting $DMG_OUT to Apple Notary Service (profile: $SKY_BRIDGE_NOTARY_PROFILE) ..."
    /usr/bin/xcrun notarytool submit "$DMG_OUT" --keychain-profile "$SKY_BRIDGE_NOTARY_PROFILE" --wait
    /usr/bin/xcrun stapler staple "$DMG_OUT"
  fi
fi

/usr/bin/hdiutil verify "$DMG_OUT"
echo ""
echo "✅ DMG ready: $DMG_OUT"
ls -lh "$DMG_OUT"
/usr/bin/shasum -a 256 "$DMG_OUT"
