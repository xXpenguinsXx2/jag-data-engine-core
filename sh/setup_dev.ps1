# setup_dev.ps1 - Bootstraps local dev environment for the repo
# - Detects suitable Python
# - Creates a virtualenv at .venv if missing
# - Installs requirements

$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $RepoRoot

Write-Host "`nBootstrapping development environment in: $RepoRoot`n" -ForegroundColor Cyan

# Detect python
Write-Host "Detecting Python..." -ForegroundColor Cyan
$PyOutput = & powershell -File "$RepoRoot\sh\detect_python.ps1" -ErrorVariable PyDetectErr -ErrorAction Continue
$PyExitCode = $LASTEXITCODE

if ($PyExitCode -ne 0) {
    Write-Host "Python detection failed (code $PyExitCode). Please install Python >= 3.9 and retry." -ForegroundColor Red
    exit $PyExitCode
}

# Last line of output is the path
$PyBin = $PyOutput[-1]
Write-Host "Using Python at: $PyBin`n" -ForegroundColor Green

# Ensure venv
$VenvPath = ".venv"
if (-not (Test-Path $VenvPath)) {
    Write-Host "Creating virtualenv at $VenvPath using $PyBin" -ForegroundColor Cyan
    & $PyBin -m venv $VenvPath
} else {
    Write-Host "Using existing virtualenv at $VenvPath" -ForegroundColor Green
}

# Determine pip path based on OS
if ($IsWindows -or $PSVersionTable.PSVersion.Major -le 5) {
    $PipPath = "$VenvPath\Scripts\pip.exe"
    $PyPath = "$VenvPath\Scripts\python.exe"
} else {
    $PipPath = "$VenvPath/bin/pip"
    $PyPath = "$VenvPath/bin/python"
}

# Upgrade pip and install requirements
Write-Host "`nUpgrading pip and installing requirements..." -ForegroundColor Cyan
& $PipPath install --upgrade pip setuptools
& powershell -File "$RepoRoot\sh\install_requirements.ps1" -PipPath $PipPath

Write-Host @"

=========== Setup Complete ===========

To activate the virtualenv:
  Windows (PowerShell):
    .\`.venv\Scripts\Activate.ps1

  Windows (Command Prompt):
    .\`.venv\Scripts\Activate.bat

  Linux/macOS:
    source .venv/bin/activate

Then run the tester app:
  streamlit run tester/app.py

Or test the data engine:
  cd jag-data-engine-core
  streamlit run tester/app.py

======================================

"@ -ForegroundColor Green

Pop-Location
exit 0
