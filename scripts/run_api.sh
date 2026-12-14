#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if [[ ! -x .venv/bin/python ]]; then
    echo "Prepará el entorno con bash scripts/setup.sh." >&2
    exit 1
fi

exec .venv/bin/python -m uvicorn main:app --host 127.0.0.1 --port 8000 "$@"
