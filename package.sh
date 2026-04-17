#!/usr/bin/env bash
# Build dist/everyspec-scraper.zip — a self-contained bundle you can email.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p dist
OUT=dist/everyspec-scraper.zip
rm -f "$OUT"
zip -q "$OUT" scraper.py schema.sql requirements.txt README.md
ls -lh "$OUT"
