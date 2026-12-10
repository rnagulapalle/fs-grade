#!/usr/bin/env bash
set -euo pipefail

VERIFIER_LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${VERIFIER_LOG_DIR}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$#" -gt 0 ]; then
  exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_settlement_incident.py" \
    --output-dir "${VERIFIER_LOG_DIR}" \
    "$@"
fi

ARTIFACT="/app/settlement_svc"
if [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/artifacts/settlement_svc/__init__.py" ]; then
  ARTIFACT="/artifacts/settlement_svc"
elif [ ! -f "${ARTIFACT}/__init__.py" ] && [ -f "/logs/artifacts/app/settlement_svc/__init__.py" ]; then
  ARTIFACT="/logs/artifacts/app/settlement_svc"
fi

exec "${PYTHON_BIN}" "${SCRIPT_DIR}/grade_settlement_incident.py" \
  --artifact "${ARTIFACT}" \
  --output-dir "${VERIFIER_LOG_DIR}"
