#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"

if [[ ! -x .venv/bin/python || ! -x .venv-airflow/bin/python ]]; then
    echo "Prepará los entornos con bash scripts/setup.sh." >&2
    exit 1
fi

export AIRFLOW_HOME
AIRFLOW_HOME=$(mktemp -d)
trap 'rm -rf -- "$AIRFLOW_HOME"' EXIT

estado=0
.venv/bin/python -B -m pytest -q -p no:cacheprovider \
    tests/test_recommendation_models.py tests/test_pipeline_io.py tests/test_api.py || estado=$?
.venv-airflow/bin/python -B -m unittest discover \
    -s tests -p test_recommendations_dag.py || estado=$?
exit "$estado"
