#!/usr/bin/env bash
# Reproducible entry point: unit tests, integration tests, full demo.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== unit tests =="
python3 tests/test_units.py

echo
echo "== integration tests =="
python3 tests/test_integration.py

echo
echo "== volume tests =="
python3 tests/test_volumes.py

echo
echo "== delivery recall tests =="
python3 tests/test_recall.py

echo
echo "== delivery package tests =="
python3 tests/test_packages.py

echo
echo "== end-to-end demo =="
python3 tests/demo.py
