# release.ps1 — упаковка релиза Hearth (фаза 5, задача 5).
#
# Собирает GUI-бинарник с бампингом версии, строит manifest.json
# (sha256 + опциональная ed25519-подпись через tools/signtool) и пакует
# архив: hearthd.exe + README.md + config.example.json + manifest.json.
#
# Запуск (из корня репозитория):
#   .\release.ps1 -Version 1.0.0
#   .\release.ps1 -Version 1.0.0 -SignKeyPath C:\keys\hearth-ed25519.hex
#
# Артефакты: dist\v<Version>\... и dist\hearth-<Version>-windows-amd64.zip.
# Приватный ключ (hex-сид, 32 байта) — только у мейнтейнера, в репозиторий
# никогда. Без -key манифест неподписан (self-update выключен by design).
param(
    [Parameter(Mandatory = $true)][string]$Version,
    [string]$SignKeyPath = '',
    [string]$DownloadBase = 'https://github.com/NordSteph/hearth/releases/download',
    [string]$OutDir = 'dist'
)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$go = 'go'
if (-not (Get-Command $go -ErrorAction SilentlyContinue)) {
    $candidate = 'C:\Program Files\Go\bin\go.exe'
    if (Test-Path $candidate) { $go = $candidate } else { throw 'go not found in PATH' }
}

# 1. GUI-сборка с бампингом версии (build.ps1 читает файл VERSION).
$versionFile = Join-Path $PSScriptRoot 'VERSION'
$hadVersionFile = Test-Path $versionFile
if ($hadVersionFile) { Copy-Item $versionFile "$versionFile.bak" -Force }
Set-Content -Path $versionFile -Value $Version -NoNewline -Encoding ascii
try {
    & .\build.ps1
} finally {
    if ($hadVersionFile) {
        Move-Item -Force "$versionFile.bak" $versionFile
    } else {
        Remove-Item $versionFile -ErrorAction SilentlyContinue
    }
}
if (-not (Test-Path hearthd.exe)) { throw 'hearthd.exe not built' }

# 2. manifest.json: sha256 + опциональная подпись (tools/signtool).
$out = Join-Path $OutDir ('v' + $Version)
New-Item -ItemType Directory -Force -Path $out | Out-Null
$manifest = Join-Path $out 'manifest.json'
$url = "$DownloadBase/v$Version/hearthd.exe"
$sigArgs = @('run', './tools/signtool', '-bin', 'hearthd.exe', '-version', $Version, '-url', $url, '-out', $manifest)
if ($SignKeyPath) { $sigArgs += @('-key', $SignKeyPath) }
& $go @sigArgs
if ($LASTEXITCODE -ne 0) { throw 'signtool failed' }

# 3. Артефакты в каталог архива.
Copy-Item hearthd.exe $out -Force
Copy-Item (Join-Path $PSScriptRoot 'release\README.md') $out -Force
Copy-Item (Join-Path $PSScriptRoot 'release\config.example.json') $out -Force

# 4. ZIP + проверка состава.
$zip = Join-Path $OutDir ('hearth-' + $Version + '-windows-amd64.zip')
if (Test-Path $zip) { Remove-Item $zip -Force }
Compress-Archive -Path (Join-Path $out '*') -DestinationPath $zip
if (-not (Test-Path $zip)) { throw 'zip not created' }

Add-Type -AssemblyName System.IO.Compression.FileSystem
$zipArchive = [System.IO.Compression.ZipFile]::OpenRead((Resolve-Path $zip).ProviderPath)
$names = @($zipArchive.Entries | ForEach-Object { $_.FullName })
$zipArchive.Dispose()
foreach ($need in @('hearthd.exe', 'manifest.json', 'README.md', 'config.example.json')) {
    if ($names -notcontains $need) { throw "zip is missing $need" }
}

# 5. Контроль sha256: манифест должен совпадать с хэшем бинарника.
$hash = (Get-FileHash hearthd.exe -Algorithm SHA256).Hash.ToLower()
$man = Get-Content $manifest -Raw | ConvertFrom-Json
if ($man.sha256 -ne $hash) { throw "manifest sha256 mismatch: $($man.sha256) vs $hash" }
if ($man.version -ne $Version) { throw "manifest version mismatch: $($man.version)" }

Write-Host "release ready: $zip"
Write-Host "manifest: $manifest (sha256 ok, version $Version, signature $(if ($man.signature) { 'yes' } else { 'no' }))"