param([switch]$Stop, [switch]$Build)
$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    $useWsl = !(Get-Command docker -ErrorAction SilentlyContinue)
    function Invoke-RelayCompose {
        if ($useWsl) {
            wsl.exe -- docker compose -f compose.dashboard.yaml @args
        } else {
            docker compose -f compose.dashboard.yaml @args
        }
        if ($LASTEXITCODE -ne 0) { throw 'Relay Compose command failed' }
    }
    if ($Stop) {
        Invoke-RelayCompose down
        return
    }
    $options = @('up', '-d', '--wait', '--wait-timeout', '120')
    if ($Build) { $options += '--build' }
    Invoke-RelayCompose @options
    if ($useWsl) {
        # A foreground Linux client keeps a WSL-only Docker daemon available.
        # This waiter exits automatically when the web container stops.
        $id = Invoke-RelayCompose ps -q web
        if ($id -match '^[a-f0-9]{12,64}$') {
            Start-Process -FilePath wsl.exe -ArgumentList '--','docker','wait',$id -WindowStyle Hidden
        }
    }
    $port = if ($env:RELAY_PORT) { $env:RELAY_PORT } else { '8080' }
    Write-Host "Relay is available at http://127.0.0.1:$port"
} finally {
    Pop-Location
}
