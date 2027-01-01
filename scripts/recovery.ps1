$ErrorActionPreference = 'Stop'
function Invoke-ProjectCompose {
    if (Get-Command docker -ErrorAction SilentlyContinue) {
        docker compose @args
    } else {
        wsl.exe -- docker compose @args
    }
    if ($LASTEXITCODE -ne 0) { throw 'Compose command failed' }
}
function Invoke-QueueCli {
    Invoke-ProjectCompose run --rm -T cli engine @args
}
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    $order = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    $job = Invoke-QueueCli submit pdf $order
    $deadline = (Get-Date).AddSeconds(18)
    do {
        $state = Invoke-QueueCli show $job | ConvertFrom-Json
        if ($state.status -eq 'running') { break }
        Start-Sleep -Milliseconds 200
    } while ((Get-Date) -lt $deadline)
    $worker = $state.worker_name
    if ($worker -notin @('worker-a','worker-b') -or $state.attempts -ne 1) { throw 'No initial worker' }
    Write-Host "Killing $worker for job $job"
    Invoke-ProjectCompose kill $worker
    try {
        Invoke-QueueCli follow $job
        $final = Invoke-QueueCli show $job | ConvertFrom-Json
        if ($final.status -ne 'completed' -or $final.attempts -ne 2 -or !$final.result.receipt) { throw 'Recovery failed' }
        if (Invoke-ProjectCompose ps --status running -q $worker) { throw 'Killed worker restarted' }
        $final.result
    } finally {
        Invoke-ProjectCompose start $worker
    }
} finally {
    Pop-Location
}
