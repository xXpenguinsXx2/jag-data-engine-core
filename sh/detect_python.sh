#!/usr/bin/env bash
# detect_python.sh
# Detect a usable Python executable and ensure minimum version.

MIN_MAJOR=3
MIN_MINOR=9

# Find python executable
if command -v python3 >/dev/null 2>&1; then
  PY=python3
elif command -v python >/dev/null 2>&1; then
  PY=python
else
  echo "No python interpreter found in PATH. Install Python ${MIN_MAJOR}.${MIN_MINOR}+ and retry."
  exit 2
fi

# Get version
PY_VER_RAW=$($PY -c 'import sys; print("{}.{}".format(sys.version_info.major, sys.version_info.minor))' 2>/dev/null)
if [ -z "$PY_VER_RAW" ]; then
  echo "Failed to query Python version from $PY"
  exit 3
fi

PY_MAJOR=$(echo "$PY_VER_RAW" | cut -d. -f1)
PY_MINOR=$(echo "$PY_VER_RAW" | cut -d. -f2)

# Compare
if [ "$PY_MAJOR" -lt "$MIN_MAJOR" ] || { [ "$PY_MAJOR" -eq "$MIN_MAJOR" ] && [ "$PY_MINOR" -lt "$MIN_MINOR" ]; }; then
  echo "Python $PY_VER_RAW found at $(command -v $PY). Minimum required is ${MIN_MAJOR}.${MIN_MINOR}."
  exit 4
fi

# Output detected python
echo "Detected Python: $PY ($(command -v $PY)), version $PY_VER_RAW"
# Print full path for callers
echo "$PY"
exit 0
