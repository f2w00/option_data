#!/usr/bin/env bash
set -e

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

nohup uv run main.py > run.log 2>&1 &
echo "main.py pid=$!"

nohup uv run ws_server.py > ws.log 2>&1 &
echo "ws_server.py pid=$!"

echo "logs: run.log, ws.log"
