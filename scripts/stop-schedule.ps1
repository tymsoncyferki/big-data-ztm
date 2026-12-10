# Stop Airflow without stopping source ingestion or HDFS.
. (Join-Path $PSScriptRoot 'common.ps1')
Invoke-ZtmCompose @('--profile','orchestration','--profile','scheduler','stop',
  'airflow-scheduler','airflow-dag-processor','airflow-api-server','airflow-postgres','heartbeat')
$legacy = @(& docker ps --quiet --filter 'label=com.docker.compose.project=big-data-ztm' --filter 'label=com.docker.compose.service=batch-scheduler')
if ($legacy.Count -gt 0 -and -not [string]::IsNullOrWhiteSpace($legacy[0])) {
    & docker stop @($legacy)
    if ($LASTEXITCODE -ne 0) { throw 'Unable to stop the legacy Python scheduler.' }
}
