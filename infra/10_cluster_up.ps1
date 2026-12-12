# WP3: start the Dataproc cluster "ghost-spark": 1 master + 3 workers, e2-standard-2 (8 vCPUs = trial limit;
# 6 of them run executors). Falls back to 2 workers, then single-node e2-standard-4.
# Disks: 70 GB pd-ssd (~34 MB/s) instead of the default 50 GB pd-standard (~6 MB/s). 4 x 70 = 280 GB fits the
# trial SSD_TOTAL_GB quota of 300 GB per region (4 x 80 did not).
# Tries the regions in $DP_REGIONS in order (default us-east1, us-east4, us-central1; override with
# DATAPROC_REGIONS in .env); the first region where a shape fits wins.
# Zone is left to Dataproc Auto Zone (--zone= empty), so the local gcloud default zone is ignored.
# The cluster deletes itself after 20 idle minutes, and in any case 4 hours after creation (--max-age). Safe to re-run: does nothing if one is already up.
# For a long backlog run set a longer cap first, e.g.  $env:DP_MAX_AGE = "12h"  (applies to newly created clusters only).
# The region that worked is saved in build\cluster_region.txt for 11_submit.ps1.
. "$PSScriptRoot\config.ps1"
$MAX_AGE = if ($env:DP_MAX_AGE) { $env:DP_MAX_AGE } else { "4h" }
New-Item -ItemType Directory -Force (Split-Path $CLUSTER_STATE) | Out-Null

foreach ($r in $DP_REGIONS) {
    if (Test-Step { & $GC dataproc clusters describe $CLUSTER --region $r --project $PROJECT }) {
        Set-Content $CLUSTER_STATE $r
        Write-Host "Cluster $CLUSTER is already running in $r." -ForegroundColor Green
        exit 0
    }
}

Remove-Item $CLUSTER_STATE -ErrorAction SilentlyContinue

# a failed create can leave a cluster in ERROR state; remove it before the next attempt
function Remove-FailedCluster([string]$r) {
    if (Test-Step { & $GC dataproc clusters describe $CLUSTER --region $r --project $PROJECT }) {
        & $GC dataproc clusters delete $CLUSTER --region $r --project $PROJECT --quiet *> $null
    }
}
$COMMON = @("--image-version", "2.2-debian12", "--max-idle", "20m", "--max-age", $MAX_AGE, "--quiet",
            "--master-boot-disk-type", "pd-ssd", "--master-boot-disk-size", "70")
$done = $false
foreach ($r in $DP_REGIONS) {
    Write-Host ""
    Write-Host "==> Region $r" -ForegroundColor Cyan
    # Dataproc 2.2 VMs have no public IP, so the subnet needs Private Google Access to reach the bucket.
    & $GC compute networks subnets update default --region $r --project $PROJECT `
        --enable-private-ip-google-access --quiet
    if ($LASTEXITCODE -ne 0) { Write-Host "Could not prepare the subnet in $r; next region." -ForegroundColor Yellow; continue }

    foreach ($n in @(3, 2)) {   # 3 workers = 8 vCPUs, the trial limit; 2 workers if that does not fit
        Write-Host "==> Create cluster $CLUSTER in $r (1 master + $n workers, e2-standard-2)" -ForegroundColor Cyan
        & $GC dataproc clusters create $CLUSTER --project $PROJECT --region $r "--zone=" @COMMON `
            --master-machine-type e2-standard-2 --worker-machine-type e2-standard-2 --num-workers $n `
            --worker-boot-disk-type pd-ssd --worker-boot-disk-size 70
        if ($LASTEXITCODE -eq 0) { $done = $true; break }
        Remove-FailedCluster $r
    }
    if (-not $done) {
        Write-Host "==> Multi-node shapes failed in $r; trying single-node e2-standard-4" -ForegroundColor Yellow
        & $GC dataproc clusters create $CLUSTER --project $PROJECT --region $r "--zone=" @COMMON `
            --single-node --master-machine-type e2-standard-4
        if ($LASTEXITCODE -eq 0) { $done = $true } else { Remove-FailedCluster $r }
    }
    if ($done) { Set-Content $CLUSTER_STATE $r; break }
}
if (-not (Test-Path $CLUSTER_STATE) -or -not (Test-Step { & $GC dataproc clusters describe $CLUSTER --region (Get-Content $CLUSTER_STATE) --project $PROJECT })) {
    Remove-Item $CLUSTER_STATE -ErrorAction SilentlyContinue
    Write-Host "FAILED: no region in [$($DP_REGIONS -join ', ')] could create the cluster. Copy the errors above and send them to Claude." -ForegroundColor Red
    exit 1
}
Write-Host ""
Write-Host "10_cluster_up done: $CLUSTER is running in $(Get-Content $CLUSTER_STATE). Next: .\infra\11_submit.ps1" -ForegroundColor Green
exit 0
