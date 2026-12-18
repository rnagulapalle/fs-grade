#!/usr/bin/env bash
set -euo pipefail

VERIFIER_LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${VERIFIER_LOG_DIR}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$#" -gt 0 ]; then
  exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_two_db_saga.py" \
    --output-dir "${VERIFIER_LOG_DIR}" \
    "$@"
fi

ARTIFACT="/app/checkout_saga"
if [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/artifacts/checkout_saga/__init__.py" ]; then
  ARTIFACT="/artifacts/checkout_saga"
elif [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/logs/artifacts/app/checkout_saga/__init__.py" ]; then
  ARTIFACT="/logs/artifacts/app/checkout_saga"
fi

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_two_db_saga.py" \
  --artifact "${ARTIFACT}" \
  --output-dir "${VERIFIER_LOG_DIR}"
