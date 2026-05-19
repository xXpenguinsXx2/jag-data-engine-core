# install_requirements.ps1
# Install dependencies from requirements.txt or pyproject.toml

param(
    [string]$PipPath = "pip"
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $RootDir

Write-Host "Using pip: $PipPath" -ForegroundColor Cyan

if (Test-Path "requirements.txt") {
    Write-Host "Installing from requirements.txt..." -ForegroundColor Cyan
    & $PipPath install --upgrade pip
    & $PipPath install -r requirements.txt
} else {
    Write-Host "No requirements.txt found."
}

# If pyproject.toml exists, prefer editable install (if project defines dependencies)
if (Test-Path "pyproject.toml") {
    $Content = Get-Content "pyproject.toml" -Raw
    if ($Content -match "\[project\]" -or $Content -match "\[tool.poetry\]") {
        Write-Host "pyproject.toml detected — installing package in editable mode" -ForegroundColor Cyan
        & $PipPath install -e .
    }
}

Write-Host "Dependency installation finished." -ForegroundColor Green
Pop-Location
exit 0
