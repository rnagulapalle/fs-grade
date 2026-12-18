#!/usr/bin/env bash
set -euo pipefail

VERIFIER_LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${VERIFIER_LOG_DIR}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$#" -gt 0 ]; then
  exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_binary_wal_mvcc.py" \
    --output-dir "${VERIFIER_LOG_DIR}" \
    "$@"
fi

ARTIFACT="/app/kvwal"
if [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/artifacts/kvwal/__init__.py" ]; then
  ARTIFACT="/artifacts/kvwal"
elif [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/logs/artifacts/app/kvwal/__init__.py" ]; then
  ARTIFACT="/logs/artifacts/app/kvwal"
fi

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_binary_wal_mvcc.py" \
  --artifact "${ARTIFACT}" \
  --output-dir "${VERIFIER_LOG_DIR}"
