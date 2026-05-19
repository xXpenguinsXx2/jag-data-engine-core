Setup scripts for local development

Files:
- `detect_python.sh` / `detect_python.ps1`: Finds a suitable Python >= 3.9 in PATH and prints its path.
- `install_requirements.sh` / `install_requirements.ps1`: Installs from requirements.txt or does an editable install from pyproject.toml.
- `setup_dev.sh` / `setup_dev.ps1`: Orchestrator that creates a .venv, installs dependencies, and prints activation instructions.

Usage:

**Windows (PowerShell):**
```powershell
powershell -ExecutionPolicy Bypass -File sh/setup_dev.ps1
```

**Linux/macOS (Bash):**
```bash
chmod +x sh/*.sh
./sh/setup_dev.sh
```

**Manual setup (all platforms):**
```bash
# Activate venv
# Windows: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate

# Install dependencies
pip install -r jag-data-engine-core/data-engine/requirements.txt
pip install -r jag-data-engine-core/tester/requirements.txt

# Run the tester app
streamlit run jag-data-engine-core/tester/app.py
```

Notes:
- The scripts aim to be safe: they will not remove files and will keep existing .venv if present.
- All required dependencies (pyarrow, pandas, streamlit, etc.) are automatically installed.
- Python 3.9+ is required.
