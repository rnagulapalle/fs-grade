#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/raftkv
cp -r "${SCRIPT_DIR}/raftkv" /app/raftkv
echo "Installed oracle raftkv to /app/raftkv"
