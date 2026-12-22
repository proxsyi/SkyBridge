#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
APP_BUNDLE="${SKY_BRIDGE_MENUBAR_OUT:-$REPO_ROOT/target/SkyBridge.app}"
MACOS_DIR="$APP_BUNDLE/Contents/MacOS"
HELPERS_DIR="$APP_BUNDLE/Contents/Helpers"
RESOURCES_DIR="$APP_BUNDLE/Contents/Resources"
STANDALONE_BIN="${SKY_BRIDGE_MENUBAR_BIN_OUT:-$REPO_ROOT/target/release/sky-bridge-menubar}"
BRIDGE_BIN="${SKY_BRIDGE_BIN:-$REPO_ROOT/target/release/sky-bridge}"

mkdir -p "$MACOS_DIR" "$HELPERS_DIR" "$RESOURCES_DIR" "$(dirname "$STANDALONE_BIN")"
# Remove the retired managed-agent helper when rebuilding over an older app bundle.
rm -f "$HELPERS_DIR/omni-deepseek-cascade"
cp "$SCRIPT_DIR/Info.plist" "$APP_BUNDLE/Contents/Info.plist"
if [[ -n "${SKY_BRIDGE_VERSION:-}" ]]; then
  /usr/libexec/PlistBuddy -c "Set :CFBundleShortVersionString ${SKY_BRIDGE_VERSION}" "$APP_BUNDLE/Contents/Info.plist"
fi
if [[ -n "${SKY_BRIDGE_BUILD_NUMBER:-}" ]]; then
  /usr/libexec/PlistBuddy -c "Set :CFBundleVersion ${SKY_BRIDGE_BUILD_NUMBER}" "$APP_BUNDLE/Contents/Info.plist"
fi

# 1. Generate macOS AppIcon.icns
TMP_ICONSET="$(mktemp -d)/AppIcon.iconset"
/usr/bin/swift "$SCRIPT_DIR/generate_icon.swift" "$TMP_ICONSET" >/dev/null
/usr/bin/iconutil -c icns "$TMP_ICONSET" -o "$RESOURCES_DIR/AppIcon.icns"
rm -rf "$(dirname "$TMP_ICONSET")"

# 2. Bundle self-contained sky_bridge_route.sh & sky-bridge daemon helper inside .app
cp "$REPO_ROOT/scripts/sky_bridge_route.sh" "$RESOURCES_DIR/sky_bridge_route.sh"
chmod +x "$RESOURCES_DIR/sky_bridge_route.sh"

if [[ -x "$BRIDGE_BIN" ]]; then
  cp "$BRIDGE_BIN" "$HELPERS_DIR/sky-bridge"
  chmod +x "$HELPERS_DIR/sky-bridge"
else
  echo "Warning: $BRIDGE_BIN not found; build sky-bridge first for a self-contained .app bundle." >&2
fi

# Older SDKs still support typed sessions. Never reuse a stale speech executable.
SPEECH_BIN="$HELPERS_DIR/sky-bridge-speech"
rm -f "$SPEECH_BIN"
SDK_VERSION="$(xcrun --sdk macosx --show-sdk-version)"
if (( ${SDK_VERSION%%.*} >= 26 )); then
  "$REPO_ROOT/scripts/build_speech_helper.sh" "$SPEECH_BIN"
else
  echo "Building without local speech: macOS SDK 26 or newer required." >&2
fi

# 3. Compile SwiftUI / AppKit / AVFoundation / ServiceManagement menu bar & trajectory app
# Explicitly pin deployment target to macOS 14.0 so the .dmg runs across Sonoma / Sequoia / Tahoe+.
ARCH="$(uname -m)"
MIN_MACOS="${SKY_BRIDGE_MIN_MACOS:-14.0}"
echo "Compiling self-contained macOS app (${ARCH}-apple-macos${MIN_MACOS}) -> $APP_BUNDLE ..."
/usr/bin/swiftc -O \
  -target "${ARCH}-apple-macos${MIN_MACOS}" \
  -parse-as-library \
  -framework SwiftUI \
  -framework AppKit \
  -framework AVFoundation \
  -framework AVKit \
  -framework CoreMedia \
  -framework ServiceManagement \
  -Xlinker -sectcreate -Xlinker __TEXT -Xlinker __info_plist -Xlinker "$SCRIPT_DIR/Info.plist" \
  "$SCRIPT_DIR/Sources/"*.swift \
  -o "$STANDALONE_BIN"

cp "$STANDALONE_BIN" "$MACOS_DIR/SkyBridgeMenuBar"
chmod +x "$MACOS_DIR/SkyBridgeMenuBar"

# 3.5 Verify every bundled Mach-O binary is 100% self-contained (zero Homebrew/local dylib leaks)
echo "Verifying bundled binaries have zero external non-system dylib dependencies..."
DYLIB_LEAKS=""
for bin in "$MACOS_DIR/SkyBridgeMenuBar" "$HELPERS_DIR/sky-bridge" "$SPEECH_BIN"; do
  [[ -x "$bin" ]] || continue
  BAD_DEPS="$(/usr/bin/otool -L "$bin" | tail -n +2 | awk '{print $1}' | grep -vE '^(/System/Library/|/usr/lib/|@rpath/|@executable_path/|@loader_path/)' || true)"
  if [[ -n "$BAD_DEPS" ]]; then
    DYLIB_LEAKS+="${bin}:\n${BAD_DEPS}\n"
  fi
done
if [[ -n "$DYLIB_LEAKS" ]]; then
  echo "ERROR: Bundled Mach-O binary links against external non-system dynamic libraries:" >&2
  printf "%b" "$DYLIB_LEAKS" >&2
  echo "Static-link the dependency (e.g., libopus.a) or bundle it into Contents/Frameworks." >&2
  exit 1
fi
echo "OK: all bundled binaries only reference Apple system libraries."

# 4. Optional explicit Developer ID code signing (for distribution DMG + notarization)
if [[ -n "${SKY_BRIDGE_SIGN_IDENTITY:-}" ]]; then
  echo "Signing inner helper and .app bundle with '$SKY_BRIDGE_SIGN_IDENTITY' (Hardened Runtime) ..."
  if [[ -x "$SPEECH_BIN" ]]; then
    /usr/bin/codesign --force --options runtime --timestamp --sign "$SKY_BRIDGE_SIGN_IDENTITY" "$SPEECH_BIN"
  fi
  if [[ -x "$HELPERS_DIR/sky-bridge" ]]; then
    /usr/bin/codesign --force --options runtime --timestamp --sign "$SKY_BRIDGE_SIGN_IDENTITY" "$HELPERS_DIR/sky-bridge"
  fi
  /usr/bin/codesign --force --options runtime --timestamp --sign "$SKY_BRIDGE_SIGN_IDENTITY" "$MACOS_DIR/SkyBridgeMenuBar"
  /usr/bin/codesign --force --options runtime --timestamp --sign "$SKY_BRIDGE_SIGN_IDENTITY" "$APP_BUNDLE"
else
  # Ad-hoc sign the assembled bundle so macOS arm64 sees a consistent bundle seal.
  /usr/bin/codesign --force --deep --sign - "$APP_BUNDLE"
fi

echo "Built self-contained app bundle: $APP_BUNDLE"
echo "Built standalone menu bar binary: $STANDALONE_BIN"
