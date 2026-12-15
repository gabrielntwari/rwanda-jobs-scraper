#!/bin/sh
set -eu
npm run build
mkdir -p dist
cp -R out/_next out/index.html out/sw.js out/manifest.webmanifest out/icon.svg dist/
