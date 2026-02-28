#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

VENV_DIR="${VENV_DIR:-.venv}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
REQ_FILE="requirements.txt"
STAMP_FILE="$VENV_DIR/.requirements.sha256"

if [[ ! -x "$VENV_DIR/bin/python" ]]; then
  echo "Creating local virtualenv at $VENV_DIR"
  "$PYTHON_BIN" -m venv "$VENV_DIR"
fi

# shellcheck disable=SC1090
source "$VENV_DIR/bin/activate"

if [[ ! -f "$REQ_FILE" ]]; then
  echo "Missing $REQ_FILE"
  exit 1
fi

REQ_HASH="$(shasum -a 256 "$REQ_FILE" | awk '{print $1}')"
OLD_HASH=""
if [[ -f "$STAMP_FILE" ]]; then
  OLD_HASH="$(cat "$STAMP_FILE" || true)"
fi

if [[ "$REQ_HASH" != "$OLD_HASH" ]]; then
  echo "Installing/updating dependencies in $VENV_DIR"
  python -m pip install --upgrade pip
  python -m pip install -r "$REQ_FILE"
  printf "%s" "$REQ_HASH" > "$STAMP_FILE"
fi

exec python mqtt_tail.py "$@"
