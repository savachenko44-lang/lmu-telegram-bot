# Start the isolated local PostgreSQL instance used by Stage 3 integration tests.
# No Windows service, no autostart. Reads credentials from the local pass file outside Git.
$base = 'C:\Users\savac\.local\share\opencode\lmu-pg'
$bin = Join-Path $base 'pg16\pgsql\bin'
$data = Join-Path $base 'pg16-data'
$log = Join-Path $base 'pg.log'
if (-not (Test-Path (Join-Path $bin 'pg_ctl.exe'))) { throw "PostgreSQL binaries not found at $bin" }
& (Join-Path $bin 'pg_ctl.exe') -D $data -l $log -o "-p 55432 -h 127.0.0.1" start
if ($LASTEXITCODE -ne 0) { throw "pg_ctl start failed" }
& (Join-Path $bin 'pg_isready.exe') -h 127.0.0.1 -p 55432
