#!/usr/bin/env bash
set -euo pipefail

VERIFIER_LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${VERIFIER_LOG_DIR}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$#" -gt 0 ]; then
  exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_migration_incident.py" \
    --output-dir "${VERIFIER_LOG_DIR}" \
    "$@"
fi

ARTIFACT="/app/migrator"
if [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/artifacts/migrator/__init__.py" ]; then
  ARTIFACT="/artifacts/migrator"
elif [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/logs/artifacts/app/migrator/__init__.py" ]; then
  ARTIFACT="/logs/artifacts/app/migrator"
fi

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_migration_incident.py" \
  --artifact "${ARTIFACT}" \
  --output-dir "${VERIFIER_LOG_DIR}"
