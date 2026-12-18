#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rm -rf /app/outbox_dispatcher
cp -r "${SCRIPT_DIR}/outbox_dispatcher" /app/outbox_dispatcher
echo "Installed oracle outbox_dispatcher to /app/outbox_dispatcher"
