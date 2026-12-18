#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/checkout_saga
cp -r "${SCRIPT_DIR}/checkout_saga" /app/checkout_saga
echo "Installed oracle checkout_saga to /app/checkout_saga"
