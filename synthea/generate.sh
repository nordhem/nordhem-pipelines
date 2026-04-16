#!/bin/bash
# Generates synthetic patient data using Synthea.
#
# The Synthea jar is NOT committed to this repo (192MB, exceeds GitHub's 100MB limit).
# Download it before running this script:
#   wget https://github.com/synthetichealth/synthea/releases/latest/download/synthea-with-dependencies.jar
#   Version used: latest stable as of April 2026
#
# Output lands in ./output/csv/ — gitignored.
# Fixed seed ensures identical output on every run (reproducible).

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JAR="$SCRIPT_DIR/synthea-with-dependencies.jar"

if [ ! -f "$JAR" ]; then
  echo "ERROR: synthea-with-dependencies.jar not found at $JAR"
  echo "Download it with:"
  echo "  wget https://github.com/synthetichealth/synthea/releases/latest/download/synthea-with-dependencies.jar"
  exit 1
fi

cd "$SCRIPT_DIR"

echo "Generating 1000 patients..."

java -jar "$JAR" \
  -p 1000 \
  Massachusetts \
  --seed 12345 \
  --exporter.csv.export=true \
  --exporter.baseDirectory=./output

echo "Done. CSVs are in ./output/csv/"
