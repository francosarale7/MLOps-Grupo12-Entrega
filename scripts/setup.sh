#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if ! command -v uv >/dev/null 2>&1; then
    echo "Instalá uv para tu usuario y agregalo al PATH." >&2
    exit 1
fi

if ! python312=$(uv python find --system --no-python-downloads 3.12); then
    uv python install 3.12
    python312=$(uv python find --system --no-python-downloads 3.12)
fi

preparar_entorno() {
    local entorno=$1 lock=$2
    if [[ ! -e "$entorno" ]]; then
        uv venv --python "$python312" "$entorno"
    fi
    if ! "$entorno/bin/python" -c 'import sys; sys.exit(not (sys.version_info[:2] == (3, 12) and sys.prefix != sys.base_prefix))'; then
        echo "El entorno $entorno existente debe ser un entorno virtual válido de Python 3.12." >&2
        return 1
    fi
    uv pip install --python "$entorno/bin/python" -r "$lock"
    uv pip check --python "$entorno/bin/python"
}

preparar_entorno .venv requirements-dev.lock.txt
preparar_entorno .venv-airflow requirements-airflow.lock.txt
