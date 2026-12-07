# Trigger the 3 ingestion DAGs with the SAME batch_id (DQ DAG fires automatically after the last one).
# Examples:
#   .\scripts\trigger_batch.ps1                                   # normal batch
#   .\scripts\trigger_batch.ps1 -BatchId batch_20261204_breach_002 -Labs breach
#   .\scripts\trigger_batch.ps1 -BatchId batch_20261204_empty_003  -Admissions empty
param(
  [string]$BatchId = ("batch_{0}_normal_001" -f (Get-Date -Format yyyyMMdd)),
  [string]$Patients = "normal",
  [string]$Labs = "normal",
  [string]$Admissions = "normal"
)
$map = @{ dag_ingest_patients = $Patients; dag_ingest_lab_results = $Labs; dag_ingest_admissions = $Admissions }
foreach ($dag in $map.Keys) {
  $json = ConvertTo-Json -Compress @{ scenario = $map[$dag]; batch_id = $BatchId }
  $b64  = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($json))
  # base64 round-trip avoids PowerShell/Docker JSON-quote escaping problems
  $cmd  = "airflow dags trigger $dag --conf `$(echo $b64 | base64 -d)"
  docker compose exec -T airflow-scheduler bash -c $cmd
}
Write-Host "Triggered batch $BatchId  ->  http://localhost:8080"
