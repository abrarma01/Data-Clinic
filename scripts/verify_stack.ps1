# ==============================================================================
# verify_stack.ps1 - Health verification script
# Run after: docker compose up -d --build
# ==============================================================================

function Get-EnvValue($name, $default) {
    if (Test-Path .env) {
        $line = Select-String -Path .env -Pattern "^\s*$name\s*=" | Select-Object -First 1
        if ($line) { return ($line.Line -split "=", 2)[1].Trim() }
    }
    return $default
}

$dwUser = Get-EnvValue "DW_POSTGRES_USER" "dq_user"
$dwDb   = Get-EnvValue "DW_POSTGRES_DB" "healthcare_dq"

Write-Host "`n=== 1. Docker Containers Status ===" -ForegroundColor Cyan
docker compose ps

Write-Host "`n=== 2. Checking HTTP Endpoints ===" -ForegroundColor Cyan
# Optional = $true  -> service belongs to a teammate (E4) and may not be added yet.
$endpoints = @(
    @{ Name = "Airflow API (:8080)"; Url = "http://localhost:8080/api/v2/monitor/health"; Optional = $false },
    @{ Name = "Pushgateway (:9091)"; Url = "http://localhost:9091/-/healthy";             Optional = $true  },
    @{ Name = "Prometheus (:9090)";  Url = "http://localhost:9090/-/healthy";             Optional = $true  },
    @{ Name = "Grafana (:3000)";     Url = "http://localhost:3000/api/health";           Optional = $true  }
)

foreach ($ep in $endpoints) {
    try {
        $resp = Invoke-WebRequest -Uri $ep.Url -UseBasicParsing -TimeoutSec 5
        Write-Host ("  [OK]   {0,-22} -> HTTP {1}" -f $ep.Name, $resp.StatusCode) -ForegroundColor Green
    } catch {
        $msg = $_.Exception.Message
        $notRunning = $msg -match "Unable to connect|actively refused|No connection could be made|refused"
        if ($ep.Optional -and $notRunning) {
            Write-Host ("  [SKIP] {0,-22} -> not running yet" -f $ep.Name) -ForegroundColor Yellow
        } else {
            Write-Host ("  [FAIL] {0,-22} -> {1}" -f $ep.Name, $msg) -ForegroundColor Red
        }
    }
}

Write-Host "`n=== 3. Checking PostgreSQL DW Tables (service: postgres-dw) ===" -ForegroundColor Cyan
$expected = @(
    "audit.pipeline_runs",
    "curated.admissions",
    "curated.lab_results",
    "curated.patients",
    "quarantine.rejected_records"
)
$sql = "SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_schema IN ('curated','quarantine','audit') ORDER BY 1;"

$output = docker compose exec -T postgres-dw psql -U $dwUser -d $dwDb -t -A -c $sql 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Host "  [FAIL] could not query postgres-dw:" -ForegroundColor Red
    $output | ForEach-Object { Write-Host ("         " + $_.ToString()) }
} else {
    $found = @($output | ForEach-Object { $_.ToString().Trim() } | Where-Object { $_ })
    foreach ($t in $expected) {
        if ($found -contains $t) {
            Write-Host ("  [OK]   {0}" -f $t) -ForegroundColor Green
        } else {
            Write-Host ("  [FAIL] {0} is missing" -f $t) -ForegroundColor Red
        }
    }
}