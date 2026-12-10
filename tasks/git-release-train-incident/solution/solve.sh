#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/release_train
cp -r "${SCRIPT_DIR}/release_train" /app/release_train
echo "Installed oracle release_train to /app/release_train"
