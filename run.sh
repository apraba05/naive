#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
export PORT="${PORT:-8000}"
echo "Naïve gateway demo → http://localhost:${PORT}"
exec go run .
