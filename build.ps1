# build.ps1 — собирает hearthd.exe для Windows (фаза 5).
#
# По умолчанию — GUI-сборка (-H windowsgui): двойной клик не открывает
# консольное окно. Для отладки — сборка с консолью: .\build.ps1 -Console
#
# Версия бьётся в бинарник (-X main.version): из файла VERSION, иначе "dev".
# Запуск: .\build.ps1   (из корня репозитория)
param(
    [switch]$Console
)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$go = 'go'
if (-not (Get-Command $go -ErrorAction SilentlyContinue)) {
    $candidate = 'C:\Program Files\Go\bin\go.exe'
    if (Test-Path $candidate) { $go = $candidate } else { throw 'go not found in PATH' }
}

# Версия: файл VERSION → иначе "dev".
$version = 'dev'
$versionFile = Join-Path $PSScriptRoot 'VERSION'
if (Test-Path $versionFile) {
    $version = (Get-Content $versionFile -Raw).Trim()
}
if (-not $version) { $version = 'dev' }

# Линковка: версия + (по умолчанию) GUI-подсистема.
$ldflags = "-X main.version=$version"
if (-not $Console) {
    $ldflags = "-H windowsgui $ldflags"
}

$sub = if ($Console) { 'console' } else { 'gui' }
Write-Host "building hearthd.exe (version=$version, subsystem=$sub)"
& $go build -ldflags $ldflags -o hearthd.exe ./cmd/hearthd
if ($LASTEXITCODE -ne 0) { throw "go build failed with exit code $LASTEXITCODE" }
Write-Host 'hearthd.exe built successfully'