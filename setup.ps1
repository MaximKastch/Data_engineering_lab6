param(
    [string]$Python = "$env:LOCALAPPDATA\Programs\Python\Python311\python.exe",
    [string]$IndexUrl = 'https://pypi.org/simple'
)
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$env:PYTHONIOENCODING = 'utf-8'
$env:PIP_CACHE_DIR = Join-Path $PSScriptRoot '.runtime\pip-cache'
if (-not (Test-Path -LiteralPath $Python)) {
    $Python = (Get-Command python -ErrorAction Stop).Source
}
& $Python -c "import sys; assert sys.platform == 'win32' and (3, 10) <= sys.version_info[:2] <= (3, 12), 'Use native CPython 3.10-3.12; Python 3.11 is recommended'"
if ($LASTEXITCODE -ne 0) { throw 'Select native CPython with -Python path\to\python.exe' }
if (-not (Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
    & $Python -m venv .venv
    if ($LASTEXITCODE -ne 0) { throw 'Could not create .venv' }
}
$LabPython = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
& $LabPython -m pip install --index-url $IndexUrl 'wheel==0.45.1' 'setuptools==75.8.2'
if ($LASTEXITCODE -ne 0) { throw 'Could not install build dependencies' }
$RequirementsFile = 'requirements.txt'
if (Test-Path -LiteralPath 'requirements-lock.txt') { $RequirementsFile = 'requirements-lock.txt' }
& $LabPython -m pip install --no-build-isolation --index-url $IndexUrl -r $RequirementsFile
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed; see README for an alternative package index' }
& $LabPython -u scripts/setup_runtime.py
if ($LASTEXITCODE -ne 0) { throw 'Runtime or CBR download failed' }
Write-Output 'Ready. Run .\run.ps1'
