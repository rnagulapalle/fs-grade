#!/usr/bin/env bash
set -euo pipefail

VERIFIER_LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${VERIFIER_LOG_DIR}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$#" -gt 0 ]; then
  exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_release_train.py" \
    --output-dir "${VERIFIER_LOG_DIR}" \
    "$@"
fi

ARTIFACT="/app/release_train"
if [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/artifacts/release_train/__init__.py" ]; then
  ARTIFACT="/artifacts/release_train"
elif [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/logs/artifacts/app/release_train/__init__.py" ]; then
  ARTIFACT="/logs/artifacts/app/release_train"
fi

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_release_train.py" \
  --artifact "${ARTIFACT}" \
  --output-dir "${VERIFIER_LOG_DIR}"
