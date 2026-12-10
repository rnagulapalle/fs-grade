#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/settlement_svc
cp -r "${SCRIPT_DIR}/settlement_svc" /app/settlement_svc
echo "Installed oracle settlement_svc to /app/settlement_svc"
