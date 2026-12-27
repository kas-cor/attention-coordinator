#!/bin/sh
set -eu

PLUGIN_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PYTHON="$PLUGIN_DIR/.venv/bin/python"

if [ ! -x "$PYTHON" ]; then
  printf '%s\n' "attention-coordinator runtime missing: $PYTHON" >&2
  printf '%s\n' "provision it with: uv sync --project '$PLUGIN_DIR' --locked --no-dev" >&2
  exit 127
fi

exec "$PYTHON" "$PLUGIN_DIR/recover_cycle.py" "$@"
