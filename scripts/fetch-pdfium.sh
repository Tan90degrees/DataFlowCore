#!/bin/sh
set -eu

destination=${1:?usage: fetch-pdfium.sh DESTINATION [amd64|arm64]}
machine=${2:-$(uname -m)}
case "$machine" in
    amd64|x86_64)
        arch=x64
        digest=bdc60126399f39fe768566a18d4be055a7b3681bc9e248e8a6656b4f6cae0aa2
        ;;
    arm64|aarch64)
        arch=arm64
        digest=042de247138f96341534cccf24ed21c2550a7245b936bb4a60d2340120000f05
        ;;
    *) echo "Unsupported PDFium architecture: $machine" >&2; exit 1 ;;
esac
archive=$(mktemp)
trap 'rm -f "$archive"' EXIT HUP INT TERM
curl -fLsS --retry 3 "https://github.com/bblanchon/pdfium-binaries/releases/download/chromium%2F8111/pdfium-linux-$arch.tgz" -o "$archive"
printf '%s  %s\n' "$digest" "$archive" | sha256sum -c -
mkdir -p "$destination"
tar -xzf "$archive" -C "$destination" lib/libpdfium.so LICENSE
