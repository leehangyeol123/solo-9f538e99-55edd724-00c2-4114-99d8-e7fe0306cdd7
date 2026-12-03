#!/usr/bin/env bash
# 本地直接启动控制面（等价于 Docker 容器内的启动命令）。
set -euo pipefail
cd "$(dirname "$0")/.."

export DRILL_RUNS_DIR="${DRILL_RUNS_DIR:-$PWD/runs}"
export ORCHESTRATOR_BASE_URL="${ORCHESTRATOR_BASE_URL:-http://127.0.0.1:${PORT:-8000}}"

echo "启动关停演练控制面: http://${HOST:-127.0.0.1}:${PORT:-8000}  (/docs)"
exec python3 -m uvicorn app.main:app --host "${HOST:-127.0.0.1}" --port "${PORT:-8000}"
