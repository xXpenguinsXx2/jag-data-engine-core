#!/usr/bin/env bash
# setup_dev.sh - Bootstraps local dev environment for the repo
# - Detects suitable Python
# - Creates a virtualenv at .venv if missing
# - Installs requirements

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "Bootstrapping development environment in: $REPO_ROOT"

# Detect python
PY_DETECT_OUTPUT=$(./sh/detect_python.sh)
RET=$?
if [ $RET -ne 0 ]; then
  echo "Python detection failed (code $RET). Please install Python >= 3.9 and retry."
  exit $RET
fi

# Last line of detect_python.sh is the path
PY_BIN=$(echo "$PY_DETECT_OUTPUT" | tail -n1)

# Ensure venv
if [ ! -d ".venv" ]; then
  echo "Creating virtualenv at .venv using $PY_BIN"
  "$PY_BIN" -m venv .venv
else
  echo "Using existing virtualenv at .venv"
fi

PIP_PATH=".venv/bin/pip"
PY_PATH=".venv/bin/python"
if [ ! -f "$PIP_PATH" ]; then
  # mac/windows compat: try Scripts
  if [ -f ".venv/Scripts/pip.exe" ]; then
    PIP_PATH=".venv/Scripts/pip.exe"
    PY_PATH=".venv/Scripts/python.exe"
  fi
fi

# Upgrade pip and install requirements
echo "Upgrading pip and installing requirements..."
"$PIP_PATH" install --upgrade pip setuptools
./sh/install_requirements.sh "$PIP_PATH"

cat <<'EOF'

Done.
To activate the virtualenv:
  source .venv/bin/activate    # Linux / macOS
  .\.venv\Scripts\Activate.ps1   # PowerShell (Windows)

Then run the tester app:
  .venv/bin/python tester/app.py   # or use `streamlit run tester/app.py`

EOF

exit 0
