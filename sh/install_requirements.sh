#!/usr/bin/env bash
# install_requirements.sh
# Usage: install_requirements.sh [pip-path]

PIP=${1:-pip}

set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT_DIR"

echo "Using pip: $PIP"

if [ -f "requirements.txt" ]; then
  echo "Installing from requirements.txt..."
  "$PIP" install --upgrade pip
  "$PIP" install -r requirements.txt
else
  echo "No requirements.txt found."
fi

# If pyproject.toml exists, prefer editable install (if project defines dependencies)
if [ -f "pyproject.toml" ]; then
  if grep -q "\[project\]" pyproject.toml || grep -q "\[tool.poetry\]" pyproject.toml; then
    echo "pyproject.toml detected — installing package in editable mode"
    "$PIP" install -e .
  fi
fi

echo "Dependency installation finished."
exit 0
