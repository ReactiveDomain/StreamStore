#!/usr/bin/env pwsh
# Seeds messages and runs EXPLAIN ANALYZE for $all forward by position (Postgres sign-off spot-check).
# Usage: ./scripts/postgres-explain-scale.ps1 -ConnectionString "Host=..."

param(
	[Parameter(Mandatory = $true)]
	[string]$ConnectionString,
	[int]$RowCount = 100000
)

$ErrorActionPreference = "Stop"

Write-Host "Seeding $RowCount rows into Postgres..."
dotnet run --project "$PSScriptRoot/../tools/PostgresScaleSeed/PostgresScaleSeed.csproj" -- `
	--connection "$ConnectionString" --rows $RowCount

Write-Host "Running EXPLAIN ANALYZE for global forward read by position..."
$explain = @"
EXPLAIN (ANALYZE, BUFFERS)
SELECT position, stream_id, version, event_id, event_type, data, metadata, created_utc, subject
FROM messages
ORDER BY position ASC
LIMIT 100;
"@

$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = "psql"
$psi.ArgumentList.Add($ConnectionString)
$psi.ArgumentList.Add("-c")
$psi.ArgumentList.Add($explain)
$psi.RedirectStandardOutput = $true
$psi.UseShellExecute = $false
$p = [System.Diagnostics.Process]::Start($psi)
$out = $p.StandardOutput.ReadToEnd()
$p.WaitForExit()
if ($p.ExitCode -ne 0) { throw "psql failed with exit code $($p.ExitCode)" }
Write-Host $out
if ($out -notmatch "Index Scan|Seq Scan on messages") {
	Write-Warning "Review plan: expected scan on messages table"
}
