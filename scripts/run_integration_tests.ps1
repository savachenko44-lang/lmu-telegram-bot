# Start local PostgreSQL, run Stage 3 integration tests, stop it afterwards.
$ErrorActionPreference = 'Stop'
$base = 'C:\Users\savac\.local\share\opencode\lmu-pg'
& (Join-Path $PSScriptRoot 'pg_start.ps1')
try {
    $pass = (Get-Content (Join-Path $base 'pg16-pass.txt') -Raw).Trim()
    $env:LMU_TEST_DATABASE_URL = "postgresql://lmu_test:$pass@127.0.0.1:55432/lmu_stage3_test"
    $env:LMU_TEST_DB_CONFIRMED = '1'
    Set-Location (Resolve-Path (Join-Path $PSScriptRoot '..'))
    python -m unittest tests.test_stage3_integration -v
    if ($LASTEXITCODE -ne 0) { throw "integration tests failed" }
}
finally {
    & (Join-Path $PSScriptRoot 'pg_stop.ps1')
}
