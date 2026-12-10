#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/migrator
cp -a "${SCRIPT_DIR}/migrator" /app/migrator
