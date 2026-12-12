# Stop any running Dataproc job on ghost-spark and delete the cluster (in whichever region it is).
# Keeps all data: the next 11_submit.ps1 resumes the stream from its checkpoint.
#   .\infra\13_cluster_down.ps1
. "$PSScriptRoot\config.ps1"
$found = $false
foreach ($r in $DP_REGIONS) {
    if (-not (Test-Step { & $GC dataproc clusters describe $CLUSTER --region $r --project $PROJECT })) { continue }
    $found = $true
    $ids = & $GC dataproc jobs list --region $r --project $PROJECT --cluster $CLUSTER --state-filter active `
        --format "value(reference.jobId)" 2>$null
    foreach ($id in $ids) {
        if ($id) {
            Invoke-Step "Kill running Dataproc job $id ($r)" {
                & $GC dataproc jobs kill $id --region $r --project $PROJECT --quiet
            }
        }
    }
    Invoke-Step "Delete cluster $CLUSTER in $r" {
        & $GC dataproc clusters delete $CLUSTER --region $r --project $PROJECT --quiet
    }
}
Remove-Item $CLUSTER_STATE -ErrorAction SilentlyContinue
if (-not $found) { Write-Host "No cluster $CLUSTER running in $($DP_REGIONS -join ', ')." -ForegroundColor Green }
Write-Host "13_cluster_down done. Data in the bucket is untouched." -ForegroundColor Green
