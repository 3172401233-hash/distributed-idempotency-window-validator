#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

python3 -m unittest discover -s tests -v
python3 -m idempotency_window.cli scenario --output artifacts/idempotency-window-report.json
