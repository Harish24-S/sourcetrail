#!/usr/bin/env bash
# Start SourceTrail on http://localhost:8000
set -e
cd "$(dirname "$0")"
if [ ! -f .env ]; then
  echo "No .env found. Run: cp .env.example .env  and add your keys." >&2
  exit 1
fi
[ -d .venv ] || { python3 -m venv .venv && .venv/bin/pip install -q -r requirements.txt; }
exec .venv/bin/uvicorn backend.main:app --host 127.0.0.1 --port "${PORT:-8000}"
