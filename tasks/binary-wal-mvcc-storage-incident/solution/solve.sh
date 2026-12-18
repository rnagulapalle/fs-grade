#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/kvwal
cp -r "${SCRIPT_DIR}/kvwal" /app/kvwal
echo "Installed oracle kvwal to /app/kvwal"
