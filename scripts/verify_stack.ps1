# ==============================================================================
# verify_stack.ps1 — E3 Task 1 Health Verification Script
# Run after `docker compose up -d --build` to verify every service & DB schema!
# ==============================================================================

Write-Host "`n=== 1. Docker Containers Status ===" -ForegroundColor Cyan
docker compose ps

Write-Host "`n=== 2. Checking HTTP Endpoints ===" -ForegroundColor Cyan
$endpoints = @(
    @{ Name = "Airflow UI (:8080)";        Url = "http://localhost:8080/health" },
    @{ Name = "Pushgateway (:9091)";       Url = "http://localhost:9091/-/healthy" },
    @{ Name = "Prometheus (:9090)";        Url = "http://localhost:9090/-/healthy" },
    @{ Name = "Grafana (:3000)";           Url = "http://localhost:3000/api/health" }
)

foreach ($ep in $endpoints) {
    try {
        $resp = Invoke-WebRequest -Uri $ep.Url -UseBasicParsing -TimeoutSec 5
        Write-Host ("  [OK]   {0,-25} -> HTTP {1}" -f $ep.Name, $resp.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] {0,-25} -> {1}" -f $ep.Name, $_.Exception.Message) -ForegroundColor Red
    }
}

Write-Host "`n=== 3. Checking PostgreSQL DW Schemas & Tables (postgres-dw) ===" -ForegroundColor Cyan
docker exec postgres-dw psql -U dq_user -d healthcare_dq -c "\dt curated.*; \dt quarantine.*; \dt audit.*;"
