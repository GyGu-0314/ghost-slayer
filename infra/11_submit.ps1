# WP3: upload the code and run the streaming job (bronze -> silver) and its checks on Dataproc.
#   .\infra\11_submit.ps1                 # stream + check, then delete the cluster
#   .\infra\11_submit.ps1 -Step check     # checks only
#   .\infra\11_submit.ps1 -KeepCluster    # leave the cluster up (it still self-deletes after 20 idle min)
# Starts the cluster first (10_cluster_up.ps1) if none is running. Job output streams to this window.
param(
    [ValidateSet("all", "stream", "check")] [string]$Step = "all",
    [switch]$KeepCluster,
    [int]$MaxFiles = 12
)
. "$PSScriptRoot\config.ps1"
$CODE = "gs://$BUCKET/code"

Invoke-Step "Build build/ghostbusters.zip" { python "$RepoRoot\scripts\make_code_zip.py" }
Invoke-Step "Upload code to $CODE/" {
    & $GC storage cp "$RepoRoot\build\ghostbusters.zip" `
        "$RepoRoot\src\ghostbusters\streaming\bronze_to_silver.py" `
        "$RepoRoot\src\ghostbusters\streaming\check_silver.py" `
        "$RepoRoot\config\evergreen_terms.txt" "$CODE/"
}

& "$PSScriptRoot\10_cluster_up.ps1"          # finds a running cluster or creates one
if ($LASTEXITCODE -ne 0) { exit 1 }
$DPR = (Get-Content $CLUSTER_STATE).Trim()
Write-Host "Using cluster $CLUSTER in $DPR (bucket is in $REGION)" -ForegroundColor DarkGray

if ($Step -in @("all", "stream")) {
    Invoke-Step "Run bronze_to_silver (processes every raw file not seen before)" {
        & $GC dataproc jobs submit pyspark "$CODE/bronze_to_silver.py" --cluster $CLUSTER --region $DPR `
            --project $PROJECT --py-files "$CODE/ghostbusters.zip" `
            '--' --root "gs://$BUCKET" --evergreen-terms "$CODE/evergreen_terms.txt" --max-files $MaxFiles
    }
}
if ($Step -in @("all", "check")) {
    Invoke-Step "Run check_silver (C3 row counts, field fill rates, duplicates)" {
        & $GC dataproc jobs submit pyspark "$CODE/check_silver.py" --cluster $CLUSTER --region $DPR `
            --project $PROJECT --py-files "$CODE/ghostbusters.zip" '--' --root "gs://$BUCKET"
    }
}

if (-not $KeepCluster) {
    Invoke-Step "Delete cluster $CLUSTER in $DPR (saves trial credit)" {
        & $GC dataproc clusters delete $CLUSTER --region $DPR --project $PROJECT --quiet
    }
    Remove-Item $CLUSTER_STATE -ErrorAction SilentlyContinue
}
Write-Host ""
Write-Host "11_submit done. Copy the lines from '== C3 row counts' to the end and send them to Claude." -ForegroundColor Green
