# build.ps1 — собирает hearthd.exe для Windows (Task 7, план Hearth).
# Запуск: .\build.ps1  (из корня репозитория)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$go = 'go'
if (-not (Get-Command $go -ErrorAction SilentlyContinue)) {
    $candidate = 'C:\Program Files\Go\bin\go.exe'
    if (Test-Path $candidate) { $go = $candidate } else { throw 'go not found in PATH' }
}

& $go build -o hearthd.exe ./cmd/hearthd
if ($LASTEXITCODE -ne 0) { throw "go build failed with exit code $LASTEXITCODE" }
Write-Host 'hearthd.exe built successfully'