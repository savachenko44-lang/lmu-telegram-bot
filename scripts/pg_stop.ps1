# Stop the isolated local PostgreSQL instance. No production impact.
$base = 'C:\Users\savac\.local\share\opencode\lmu-pg'
$bin = Join-Path $base 'pg16\pgsql\bin'
$data = Join-Path $base 'pg16-data'
& (Join-Path $bin 'pg_ctl.exe') -D $data stop -m fast
if ($LASTEXITCODE -ne 0) { throw "pg_ctl stop failed" }
