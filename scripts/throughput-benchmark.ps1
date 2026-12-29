#!/usr/bin/env pwsh
# Runs the tools/Benchmark client against the containerized hosts from docker-compose.benchmark.yml
# (SQLite on :8080, Postgres on :8081) across batch sizes, and prints a comparison.
#
# Bring the topology up first:
#   docker compose -f docker-compose.benchmark.yml up --build -d
# Then:
#   scripts/throughput-benchmark.ps1 -Batches 10,65,1000

param(
    [int[]] $Batches = @(10, 65, 1000),
    [int]   $PerWriter = 2500,
    [int]   $Writers = 4,
    [int]   $Readers = 8,
    [int]   $Seed = 1000,
    [int]   $EventSize = 1440,
    # IPv4, not localhost: avoids the stale ::1 WSL relay on Docker Desktop/Windows after a recreate.
    [string] $SqliteTarget = "esdb://127.0.0.1:8080?tls=false",
    [string] $PostgresTarget = "esdb://127.0.0.1:8081?tls=false",
    [switch] $IncludeKurrentDB,
    [string] $KurrentDbTarget = "esdb://127.0.0.1:2113?tls=false"
)

$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent $PSScriptRoot
$bench = Join-Path $repo "tools/Benchmark/Benchmark.csproj"

dotnet build $bench -c Release --nologo -v q | Out-Null
if ($LASTEXITCODE -ne 0) { throw "The benchmark client did not build." }

function Run([string]$target, [int]$batch) {
    $env:TARGET = $target; $env:BATCH = "$batch"; $env:PER_WRITER = "$PerWriter"
    $env:WRITERS = "$Writers"; $env:READERS = "$Readers"; $env:SEED = "$Seed"; $env:EVENT_SIZE = "$EventSize"
    & dotnet run --project $bench -c Release --no-build | Out-Null      # warmup
    & dotnet run --project $bench -c Release --no-build
}

foreach ($batch in $Batches) {
    Write-Host "### batch $batch ###"
    Write-Host "  SQLite (container, over network):"
    Run $SqliteTarget $batch | Select-String 'WRITE|READ' | ForEach-Object { "    $_" }
    Write-Host "  Postgres (container, over network):"
    Run $PostgresTarget $batch | Select-String 'WRITE|READ' | ForEach-Object { "    $_" }
    if ($IncludeKurrentDB) {
        Write-Host "  KurrentDB (standard docker node):"
        Run $KurrentDbTarget $batch | Select-String 'WRITE|READ' | ForEach-Object { "    $_" }
    }
}
