param([switch]$SkipTests)
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$env:PYTHONIOENCODING = 'utf-8'
$LabPython = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $LabPython)) { throw 'Run .\setup.ps1 first' }
New-Item -ItemType Directory -Path 'results' -Force | Out-Null
if (-not $SkipTests) {
    & $LabPython -m unittest discover -s tests -v
    if ($LASTEXITCODE -ne 0) { throw 'Tests failed' }
}
& $LabPython -u -m src run
if ($LASTEXITCODE -ne 0) { throw 'Pipeline failed' }
& $LabPython -m src verify
if ($LASTEXITCODE -ne 0) { throw 'Physical-table verification failed' }
& $LabPython -c "import importlib.metadata as m,pathlib; pathlib.Path('requirements-lock.txt').write_text('\n'.join(sorted(d.metadata['Name']+'=='+d.version for d in m.distributions()))+'\n',encoding='utf-8')"
if ($LASTEXITCODE -ne 0) { throw 'Could not save environment lock' }
& $LabPython -m src package
if ($LASTEXITCODE -ne 0) { throw 'Report or archive validation failed' }
