# Exécuter depuis PowerShell avec Docker Desktop démarré.
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    docker compose up --build -d
    if ($LASTEXITCODE -ne 0) { throw 'Échec du démarrage Docker Compose.' }
    $ready = $false
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        try {
            $scheduler = Invoke-RestMethod 'http://localhost:18081/health' -TimeoutSec 3
            $worker = Invoke-WebRequest 'http://localhost:18090/' -TimeoutSec 3 -UseBasicParsing
            if ($scheduler.scheduler.status -eq 'healthy' -and $worker.StatusCode -eq 200) {
                $available = docker compose exec -T airflow airflow dags list -o plain
                if ($available -match 'livraisons_olist') { $ready = $true; break }
            }
        } catch {}
        Start-Sleep -Seconds 5
    }
    if (-not $ready) { throw 'Le DAG ou le moteur Spark est indisponible. Consulter docker compose logs airflow worker.' }
    $runId = 'demo_' + (Get-Date -Format 'yyyyMMdd_HHmmss')
    docker compose exec -T airflow airflow dags trigger livraisons_olist --run-id $runId
    if ($LASTEXITCODE -ne 0) { throw 'Airflow a refusé le déclenchement.' }
    Write-Host "Exécution $runId démarrée. Dashboard http://localhost:18090 et suivi http://localhost:18081."
} finally {
    Pop-Location
}

