#!/bin/bash
set -euo pipefail

app=$1
project=extensions/safari/FetchmarkSafari/FetchmarkSafari.xcodeproj
plist="$app/Contents/Info.plist"
executable=$(plutil -extract CFBundleExecutable raw "$plist")
architectures=$(lipo -archs "$app/Contents/MacOS/$executable")
output=$(mktemp -d)
trap 'rm -rf "$output"' EXIT

xcodebuild -project "$project" -target 'FetchmarkSafari Extension' \
  -configuration Release -quiet build \
  "SYMROOT=$output" "OBJROOT=$output/obj" \
  "ARCHS=$architectures" ONLY_ACTIVE_ARCH=NO \
  "FETCHMARK_BUNDLE_ID=$(plutil -extract CFBundleIdentifier raw "$plist")" \
  "MARKETING_VERSION=$(plutil -extract CFBundleShortVersionString raw "$plist")" \
  "CURRENT_PROJECT_VERSION=$(plutil -extract CFBundleVersion raw "$plist")" \
  CODE_SIGN_IDENTITY=- CODE_SIGNING_REQUIRED=NO ENABLE_DEBUG_DYLIB=NO

mkdir -p "$app/Contents/PlugIns"
ditto "$output/Release/FetchmarkSafari Extension.appex" "$app/Contents/PlugIns/FetchmarkSafari Extension.appex"
