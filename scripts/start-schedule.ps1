# Enable Airflow scheduling from Windows PowerShell.
. (Join-Path $PSScriptRoot 'common.ps1')
$null = Assert-ZtmSecret 'AIRFLOW_DB_PASSWORD'
$null = Assert-ZtmSecret 'AIRFLOW_JWT_SECRET'
# Ensure the legacy Python loop is not still scheduling the same batch.
$legacy = @(& docker ps --quiet --filter 'label=com.docker.compose.project=big-data-ztm' --filter 'label=com.docker.compose.service=batch-scheduler')
if ($legacy.Count -gt 0 -and -not [string]::IsNullOrWhiteSpace($legacy[0])) {
    & docker stop @($legacy)
    if ($LASTEXITCODE -ne 0) { throw 'Unable to stop the legacy Python scheduler.' }
}
Invoke-ZtmCompose @('--profile','analytics','build','batch-runner')
Invoke-ZtmCompose @('--profile','orchestration','up','-d','--build',
  'airflow-postgres','airflow-init','airflow-api-server','airflow-dag-processor','airflow-scheduler')
Invoke-ZtmCompose @('--profile','scheduler','up','-d','--no-deps','heartbeat')
Write-Host 'Airflow UI: http://localhost:8080'
