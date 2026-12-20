<#
.SYNOPSIS
    Project 17 — Pipeline Start, Synchronized Demo Reset & Status Helper.

.EXAMPLE
    .\demo.ps1 start
    .\demo.ps1 reset
    .\demo.ps1 status
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet("start", "reset", "status")]
    [string]$Action = "status"
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$ComposeFile = Join-Path $RepoRoot "infra\docker-compose.yml"
$Topics = @(
    "clinic-events-raw",
    "pharmacy-events-raw",
    "clinic-events-clean",
    "pharmacy-events-clean",
    "clinic-events-dlq",
    "pharmacy-events-dlq"
)

function Write-Step([string]$Msg) {
    Write-Host "`n==> $Msg" -ForegroundColor Cyan
}

function Wait-PostgresReady([int]$TimeoutSec = 60) {
    Write-Step "Waiting for PostgreSQL (clinic_queue) to accept connections..."
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        docker exec postgres pg_isready -U admin -d clinic_queue 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) {
            Write-Host "PostgreSQL is ready." -ForegroundColor Green
            return
        }
        Start-Sleep -Seconds 2
    }
    throw "Timed out waiting for PostgreSQL after ${TimeoutSec}s."
}

function Wait-NiFiReady([int]$TimeoutSec = 120) {
    Write-Step "Waiting for Apache NiFi HTTPS API (https://localhost:8443)..."
    $checkPy = @'
import ssl, urllib.request, urllib.error
try:
    ctx = ssl._create_unverified_context()
    r = urllib.request.urlopen("https://localhost:8443/nifi-api/system-diagnostics", context=ctx, timeout=3)
    print(r.status)
except urllib.error.HTTPError as e:
    print(e.code)
except Exception:
    print("WAIT")
'@
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        $ok = ($checkPy | python -).Trim()
        if ($LASTEXITCODE -eq 0 -and $ok -match "^(200|401|403)$") {
            Write-Host "NiFi API is ready (HTTP $ok)." -ForegroundColor Green
            return
        }
        Start-Sleep -Seconds 3
    }
    throw "Timed out waiting for NiFi API after ${TimeoutSec}s (last response: $ok)."
}

function Set-NiFiProcessGroupState([string]$TargetState) {
    $py = @"
import sys, time
sys.path.insert(0, r'$RepoRoot\nifi')
from deploy_flow import NiFiClient, DEFAULT_NIFI_URL, DEFAULT_USERNAME, DEFAULT_PASSWORD, PROCESS_GROUP_NAME

client = NiFiClient(DEFAULT_NIFI_URL, DEFAULT_USERNAME, DEFAULT_PASSWORD)
client.authenticate()
root_id = client.get_root_pg_id()
pgs = client.find_process_groups_by_name(root_id, PROCESS_GROUP_NAME)
if not pgs:
    print(f"Process Group '{PROCESS_GROUP_NAME}' not found; skipping state change.")
    sys.exit(0)
pg_id = pgs[0]['id']
client.request_json('PUT', f'/nifi-api/flow/process-groups/{pg_id}', {'id': pg_id, 'state': '$TargetState'})
if '$TargetState' == 'STOPPED':
    deadline = time.monotonic() + 25.0
    while time.monotonic() < deadline:
        procs = client.request_json('GET', f'/nifi-api/flow/process-groups/{pg_id}')['processGroupFlow']['flow'].get('processors', [])
        busy = [p for p in procs if p['status']['runStatus'] == 'Running' or p['status']['aggregateSnapshot'].get('activeThreadCount', 0) > 0]
        if not busy:
            break
        time.sleep(0.5)
    # Empty any buffered FlowFiles so stale messages cannot leak after reset
    drop = client.request_json('POST', f'/nifi-api/process-groups/{pg_id}/empty-all-connections-requests')['dropRequest']
    drop_id = drop['id']
    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        st = client.request_json('GET', f'/nifi-api/process-groups/{pg_id}/empty-all-connections-requests/{drop_id}')['dropRequest']
        if st.get('finished'):
            break
        time.sleep(0.3)
    try:
        client.request_json('DELETE', f'/nifi-api/process-groups/{pg_id}/empty-all-connections-requests/{drop_id}')
    except Exception:
        pass
print(f"NiFi Process Group '{PROCESS_GROUP_NAME}' -> $TargetState")
"@
    $py | python -
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to set NiFi Process Group state to $TargetState"
    }
}

function Stop-SparkJobs {
    Write-Step "Stopping spark-clinic and spark-pharmacy Compose services..."
    docker compose -f $ComposeFile stop spark-clinic spark-pharmacy
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to stop Spark Compose services."
    }
    Write-Host "Spark services stopped cleanly." -ForegroundColor Green
}

function Start-SparkJobs {
    Write-Step "Starting spark-clinic (:4040) and spark-pharmacy (:4041) Compose services..."
    docker compose -f $ComposeFile up -d --build spark-clinic spark-pharmacy
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to start Spark Compose services."
    }
    Start-Sleep -Seconds 5
}

function Show-Status {
    Write-Step "Docker Containers"
    docker compose -f $ComposeFile ps -a

    Write-Step "Spark Streaming Services"
    $sparkPs = docker compose -f $ComposeFile ps -a spark-clinic spark-pharmacy 2>$null
    if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace(($sparkPs -join ""))) {
        $sparkPs
    } else {
        Write-Host "(spark-clinic / spark-pharmacy containers not created)" -ForegroundColor Yellow
    }

    Write-Step "Kafka Topics"
    $tlist = docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --exclude-internal 2>$null
    if ($LASTEXITCODE -eq 0) {
        $tlist | Select-String "PartitionCount"
    } else {
        Write-Host "(kafka container not running)" -ForegroundColor Yellow
    }

    Write-Step "PostgreSQL Table Row Counts"
    $sql = @"
SELECT tbl, cnt FROM (
    SELECT 'clinic_events' AS tbl, COUNT(*) AS cnt FROM clinic_events
    UNION ALL SELECT 'pharmacy_events', COUNT(*) FROM pharmacy_events
    UNION ALL SELECT 'active_clinic_queue', COUNT(*) FROM active_clinic_queue
    UNION ALL SELECT 'active_pharmacy_queue', COUNT(*) FROM active_pharmacy_queue
    UNION ALL SELECT 'room_status', COUNT(*) FROM room_status
    UNION ALL SELECT 'clinic_metrics', COUNT(*) FROM clinic_metrics
    UNION ALL SELECT 'pharmacy_metrics', COUNT(*) FROM pharmacy_metrics
    UNION ALL SELECT 'operational_alerts', COUNT(*) FROM operational_alerts
) t ORDER BY tbl;
"@
    $rows = docker exec postgres psql -U admin -d clinic_queue -c $sql 2>$null
    if ($LASTEXITCODE -eq 0) { $rows } else { Write-Host "(postgres container not running)" -ForegroundColor Yellow }
}

switch ($Action) {
    "start" {
        if (-not $env:PG_HOST_PORT) {
            $pg5432 = Get-NetTCPConnection -LocalPort 5432 -State Listen -ErrorAction SilentlyContinue
            if ($pg5432) {
                $env:PG_HOST_PORT = "5433"
                Write-Host "Host port 5432 is already in use; mapping Docker PostgreSQL to PG_HOST_PORT=5433." -ForegroundColor Yellow
            }
        }
        Write-Step "Starting core Docker Compose services (Kafka, PostgreSQL, NiFi)..."
        docker compose -f $ComposeFile up -d kafka kafka-init postgres nifi
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to start core Docker Compose services."
        }

        Wait-PostgresReady
        Write-Step "Ensuring PostgreSQL schema & indexes are applied..."
        docker exec postgres psql -U admin -d clinic_queue -f /docker-entrypoint-initdb.d/01_schema.sql | Out-Null
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to apply PostgreSQL schema (/docker-entrypoint-initdb.d/01_schema.sql)."
        }

        Write-Step "Ensuring all 6 Kafka topics exist (3 partitions, RF=1)..."
        $topicListStr = $Topics -join " "
        docker exec kafka bash -lc "for t in $topicListStr; do /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic `$t --partitions 3 --replication-factor 1; done"

        Wait-NiFiReady
        Write-Step "Deploying & starting Apache NiFi ETL flow..."
        python (Join-Path $RepoRoot "nifi\deploy_flow.py")

        Start-SparkJobs
        Show-Status

        Write-Host "`nPipeline is ready!" -ForegroundColor Green
        Write-Host "  Dashboard : streamlit run dashboard\app.py --server.port 8501  (http://localhost:8501)"
        Write-Host "  NiFi UI   : https://localhost:8443/nifi  (admin / adminadmin123)"
        Write-Host "  Spark UIs : http://localhost:4040 (Clinic) | http://localhost:4041 (Pharmacy)"
        Write-Host "  Simulator : python generator\simulator.py --bootstrap-servers localhost:29092 --mode busy --bad-event-rate 0.10 --speed 2.0"
    }

    "reset" {
        Stop-SparkJobs

        Write-Step "Stopping NiFi Clinic-Pharmacy-ETL Process Group & draining queues..."
        Set-NiFiProcessGroupState "STOPPED"

        Write-Step "Recreating all 6 Kafka topics cleanly (3 partitions, RF=1)..."
        foreach ($t in $Topics) {
            docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --if-exists --topic $t 2>$null | Out-Null
        }
        $deadline = (Get-Date).AddSeconds(20)
        while ((Get-Date) -lt $deadline) {
            $existing = docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
            $stillThere = $Topics | Where-Object { $existing -contains $_ }
            if (-not $stillThere) { break }
            Start-Sleep -Seconds 1
        }
        foreach ($t in $Topics) {
            docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $t --partitions 3 --replication-factor 1 | Out-Null
            if ($LASTEXITCODE -ne 0) { throw "Failed to recreate Kafka topic '$t'." }
        }
        Write-Host "Recreated all 6 Kafka topics." -ForegroundColor Green

        Write-Step "Clearing Spark Structured Streaming checkpoints..."
        docker compose -f $ComposeFile run --rm --no-deps --entrypoint bash spark-clinic -lc "rm -rf /checkpoints/clinic_job /checkpoints/pharmacy_job"
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to clear Spark checkpoints."
        }

        Write-Step "Truncating all 8 PostgreSQL tables (RESTART IDENTITY)..."
        docker exec postgres psql -U admin -d clinic_queue -c "TRUNCATE clinic_events, pharmacy_events, active_clinic_queue, active_pharmacy_queue, room_status, clinic_metrics, pharmacy_metrics, operational_alerts RESTART IDENTITY;"

        Write-Step "Restarting NiFi Clinic-Pharmacy-ETL Process Group..."
        Set-NiFiProcessGroupState "RUNNING"

        Start-SparkJobs
        Show-Status
        Write-Host "`nFull synchronized demo reset complete (Postgres + Kafka + NiFi + Spark)." -ForegroundColor Green
    }

    "status" {
        Show-Status
    }
}
