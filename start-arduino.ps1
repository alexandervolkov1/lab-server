param(
    [string]$Config = (Join-Path $PSScriptRoot 'examples\arduino.toml')
)

$ErrorActionPreference = 'Stop'

$project = $PSScriptRoot
$config = (Resolve-Path -LiteralPath $Config).ProviderPath

Push-Location $project

try {
    Write-Host 'Starting lab-server with Arduino configuration...'
    Write-Host "Config: $config"
    Write-Host 'Press Ctrl+C to stop.'

    cargo run --locked --release -- --config $config

    if ($LASTEXITCODE -ne 0) {
        throw "lab-server exited with code $LASTEXITCODE"
    }
}
finally {
    Pop-Location
}
