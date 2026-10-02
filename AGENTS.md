  # Repository Guidelines

## Project Structure & Module Organization

The project is an Arrow-native, snapshot-based data engine with a Streamlit-based testing interface and PostgreSQL Parquet support.

- **`.\data-engine\`**: Contains the core engine implementation.
    - **`.\data-engine\core\`**: Modular components for manifests, I/O, transforms, compaction, and schemas.
    - **`.\data-engine\engine.py`**: The primary coordinator for engine operations.
- **`.\tester\`**: A Streamlit application for manual testing and visualization.
    - **`.\tester\app.py`**: Entry point for the Streamlit UI (runs on port 8501).
- **`.\postgres\`**: PostgreSQL service with Parquet FDW extension for querying parquet files.
    - **`.\postgres\Dockerfile`**: PostgreSQL 16 with parquet_fdw extension.
    - **`.\postgres\init-db.sh`**: Initialization script for extensions and schemas.
    - **`.\postgres\README.md`**: PostgreSQL usage guide.
- **`.\smoke_tests\`**: Throwaway scripts for rapid development iteration and core validation.
- **`.\sh\`**: Cross-platform automation scripts for environment setup and dependency management.

## Build, Test, and Development Commands

### Development Setup
- **Windows**: `powershell -ExecutionPolicy Bypass -File .\sh\setup_dev.ps1`
- **Linux/macOS**: `chmod +x .\sh\*.sh && .\sh\setup_dev.sh`

### Docker Lifecycle (via Makefile)
- **Build all services**: `make build-all`
- **Start services (detached)**: `make up-detached` (Opens Streamlit in the browser)
- **Stop services**: `make down`
- **Full cleanup**: `make clean` (Removes containers, volumes, and images)
- **PostgreSQL access**: `make psql` (Connects to PostgreSQL shell)
- **PostgreSQL logs**: `make postgres-logs` (Stream PostgreSQL logs)

### Running the App Locally
- **Direct run**: `streamlit run .\tester\app.py`

## Coding Style & Naming Conventions

- **Language**: Python 3.10+
- **Style**: Follows standard PEP 8 conventions.
- **Dependencies**: Managed via `.\data-engine\pyproject.toml` and `.\tester\requirements.txt`. Key libraries include `pyarrow`, `pandas`, and `streamlit`.

## Testing Guidelines

- **Smoke Tests**: Execute individual scripts in `.\smoke_tests\` directly with Python.
    - Example: `python .\smoke_tests\tmp_fs_test.py`
- **Development Iteration**: Keep test scripts short, focused on a single concern, and run them from the project root.

## Commit Guidelines

- **Style**: Use concise, imperative descriptions.
- **Examples**:
    - `fix manifest creation and archiving`
    - `data core revisions`
    - `adding core functionality`
