#!/usr/bin/env bash
set -euo pipefail

VERIFIER_LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${VERIFIER_LOG_DIR}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$#" -gt 0 ]; then
  exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_outbox_fencing.py" \
    --output-dir "${VERIFIER_LOG_DIR}" \
    "$@"
fi

ARTIFACT="/app/outbox_dispatcher"
if [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/artifacts/outbox_dispatcher/__init__.py" ]; then
  ARTIFACT="/artifacts/outbox_dispatcher"
elif [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/logs/artifacts/app/outbox_dispatcher/__init__.py" ]; then
  ARTIFACT="/logs/artifacts/app/outbox_dispatcher"
fi

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_outbox_fencing.py" \
  --artifact "${ARTIFACT}" \
  --output-dir "${VERIFIER_LOG_DIR}"
