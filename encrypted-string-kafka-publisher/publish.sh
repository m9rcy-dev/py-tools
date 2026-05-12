#!/usr/bin/env bash
set -euo pipefail

VENV_DIR=".venv"

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 not found. Please install Python 3.10+ first." >&2
  exit 1
fi

if [ ! -d "$VENV_DIR" ]; then
  echo "Creating Python virtual environment..."
  python3 -m venv "$VENV_DIR"
fi

# shellcheck disable=SC1091
source "$VENV_DIR/bin/activate"

echo "Installing Python dependencies..."
python -m pip install --upgrade pip
python -m pip install -r requirements.txt

: "${BOOTSTRAP_SERVER:=localhost:9092}"
: "${TOPIC:=encrypted-string-events}"
: "${MESSAGE_KEY:=message-1}"
: "${ENCRYPTION_KEY_ID:=key-v1}"
: "${EFFECTIVE_DATETIME:=$(date -Iseconds)}"

if [ -z "${ENCRYPTION_KEY:-}" ]; then
  echo "ENCRYPTION_KEY is required. It must be a 64-character hex AES-256 key." >&2
  echo "Example for local testing only:" >&2
  echo "export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff" >&2
  exit 1
fi

if [ -n "${VALUE:-}" ] && [ -n "${VALUE_FILE:-}" ]; then
  echo "Set either VALUE or VALUE_FILE, not both." >&2
  exit 1
fi

if [ -z "${VALUE:-}" ] && [ -z "${VALUE_FILE:-}" ]; then
  echo "Either VALUE or VALUE_FILE is required." >&2
  echo "Example:" >&2
  echo "export VALUE='hello encrypted kafka'" >&2
  exit 1
fi

PYTHON_ARGS=(
  publish_encrypted_string.py
  --bootstrap-server "$BOOTSTRAP_SERVER"
  --topic "$TOPIC"
  --message-key "$MESSAGE_KEY"
  --encryption-key "$ENCRYPTION_KEY"
  --encryption-key-id "$ENCRYPTION_KEY_ID"
  --effective-datetime "$EFFECTIVE_DATETIME"
)

if [ -n "${VALUE:-}" ]; then
  PYTHON_ARGS+=(--value "$VALUE")
else
  PYTHON_ARGS+=(--value-file "$VALUE_FILE")
fi

python "${PYTHON_ARGS[@]}"
