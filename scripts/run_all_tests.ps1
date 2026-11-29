# Full Stage 1/2/3 suite on the isolated local PostgreSQL instance.
$ErrorActionPreference = 'Stop'
$base = 'C:\Users\savac\.local\share\opencode\lmu-pg'
& (Join-Path $PSScriptRoot 'pg_start.ps1')
try {
    $pass = (Get-Content (Join-Path $base 'pg16-pass.txt') -Raw).Trim()
    $env:LMU_TEST_DATABASE_URL = "postgresql://lmu_test:$pass@127.0.0.1:55432/lmu_stage3_test"
    $env:LMU_TEST_DB_CONFIRMED = '1'
    Set-Location (Resolve-Path (Join-Path $PSScriptRoot '..'))
    python -m unittest discover -s tests -v
    if ($LASTEXITCODE -ne 0) { throw "full suite failed in system Python" }
    & 'C:\Users\savac\AppData\Local\Temp\opencode\lmu-stage1-venv\Scripts\python.exe' -m unittest discover -s tests -v
    if ($LASTEXITCODE -ne 0) { throw "full suite failed in pinned venv" }
}
finally {
    & (Join-Path $PSScriptRoot 'pg_stop.ps1')
}
