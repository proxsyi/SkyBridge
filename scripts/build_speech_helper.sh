#!/usr/bin/env bash
# Builds the on-device speech helper. Needs Xcode 26 or later.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${1:-$REPO_ROOT/target/release/sky-bridge-speech}"
mkdir -p "$(dirname "$OUT")"
xcrun swiftc -O -target "$(uname -m)-apple-macos14.0" \
  "$REPO_ROOT/apps/SpeechHelper/main.swift" -o "$OUT"
echo "Built $OUT"
