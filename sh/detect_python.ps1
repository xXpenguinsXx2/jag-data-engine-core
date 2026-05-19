# detect_python.ps1
# Detect a usable Python executable and ensure minimum version.

param(
    [int]$MinMajor = 3,
    [int]$MinMinor = 9
)

$ErrorActionPreference = "Stop"

# Find python executable
$PyCmd = $null
if (Get-Command python3 -ErrorAction SilentlyContinue) {
    $PyCmd = "python3"
} elseif (Get-Command python -ErrorAction SilentlyContinue) {
    $PyCmd = "python"
} else {
    Write-Host "No python interpreter found in PATH. Install Python ${MinMajor}.${MinMinor}+ and retry." -ForegroundColor Red
    exit 2
}

# Get version
try {
    $PyVerRaw = & $PyCmd -c 'import sys; print("{}.{}".format(sys.version_info.major, sys.version_info.minor))'
} catch {
    Write-Host "Failed to query Python version from $PyCmd" -ForegroundColor Red
    exit 3
}

$PyMajor, $PyMinor = $PyVerRaw.Split('.')
$PyMajor = [int]$PyMajor
$PyMinor = [int]$PyMinor

# Compare
if ($PyMajor -lt $MinMajor -or ($PyMajor -eq $MinMajor -and $PyMinor -lt $MinMinor)) {
    Write-Host "Python $PyVerRaw found. Minimum required is ${MinMajor}.${MinMinor}." -ForegroundColor Red
    exit 4
}

$PyPath = (Get-Command $PyCmd).Source
Write-Host "Detected Python: $PyCmd ($PyPath), version $PyVerRaw" -ForegroundColor Green
Write-Host $PyPath
exit 0
