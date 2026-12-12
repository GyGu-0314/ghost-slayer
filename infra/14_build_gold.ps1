# WP4: upload code + config and run build_gold (silver -> gold star schema) on Dataproc.
#   .\infra\14_build_gold.ps1                # build gold, then delete the cluster
#   .\infra\14_build_gold.ps1 -KeepCluster   # leave the cluster up (it still self-deletes after 20 idle min)
# Run it after 11_submit.ps1 (gold is rebuilt from whatever silver holds). Starts a cluster if none is running.
# Output: gs://$BUCKET/gold/<7 tables>/ and gs://$BUCKET/reports/gold_summary/ (also printed at the end).
param([switch]$KeepCluster)
. "$PSScriptRoot\config.ps1"
$CODE = "gs://$BUCKET/code"

Invoke-Step "Build build/ghostbusters.zip" { python "$RepoRoot\scripts\make_code_zip.py" }
Invoke-Step "Upload code to $CODE/" {
    & $GC storage cp "$RepoRoot\build\ghostbusters.zip" "$RepoRoot\src\ghostbusters\history\build_gold.py" "$CODE/"
}
Invoke-Step "Upload config to $CODE/config/" {
    & $GC storage cp "$RepoRoot\config\city_to_state.csv" "$RepoRoot\config\title_rules.yaml" `
        "$RepoRoot\config\pay_laws.csv" "$CODE/config/"
}

& "$PSScriptRoot\10_cluster_up.ps1"          # finds a running cluster or creates one
if ($LASTEXITCODE -ne 0) { exit 1 }
$DPR = (Get-Content $CLUSTER_STATE).Trim()
Write-Host "Using cluster $CLUSTER in $DPR (bucket is in $REGION)" -ForegroundColor DarkGray

Invoke-Step "Run build_gold (full recompute of gold/)" {
    & $GC dataproc jobs submit pyspark "$CODE/build_gold.py" --cluster $CLUSTER --region $DPR `
        --project $PROJECT --py-files "$CODE/ghostbusters.zip" `
        '--' --root "gs://$BUCKET" --config-dir "$CODE/config"
}

if (-not $KeepCluster) {
    Invoke-Step "Delete cluster $CLUSTER in $DPR (saves trial credit)" {
        & $GC dataproc clusters delete $CLUSTER --region $DPR --project $PROJECT --quiet
    }
    Remove-Item $CLUSTER_STATE -ErrorAction SilentlyContinue
}
Write-Host ""
Write-Host "14_build_gold done. Copy the '[build_gold] {' block near the end and send it to Claude." -ForegroundColor Green
