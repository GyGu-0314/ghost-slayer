# WP3: stop any running Dataproc job and delete everything the streaming job produced, so the next
# 11_submit.ps1 replays all raw snapshots from scratch (plan section 10: "delete checkpoints/ and silver/").
# Deletes ONLY  silver/  checkpoints/  logs/  reports/  gold/ . Never touches raw/, registry/ or code/.
#   .\infra\12_reset_silver.ps1          # asks you to type RESET first
. "$PSScriptRoot\config.ps1"

foreach ($r in $DP_REGIONS) {
    $ids = & $GC dataproc jobs list --region $r --project $PROJECT --cluster $CLUSTER --state-filter active `
        --format "value(reference.jobId)" 2>$null
    foreach ($id in $ids) {
        if ($id) {
            Invoke-Step "Kill running Dataproc job $id ($r)" {
                & $GC dataproc jobs kill $id --region $r --project $PROJECT --quiet
            }
        }
    }
}

$prefixes = @("silver", "checkpoints", "logs", "reports", "gold")
Write-Host ""
Write-Host "About to delete from gs://$BUCKET : $($prefixes -join '/, ')/   (raw/, registry/, code/ are kept)" -ForegroundColor Yellow
$answer = Read-Host "Type RESET to continue"
if ($answer -ne "RESET") { Write-Host "Cancelled, nothing deleted."; exit 0 }

foreach ($p in $prefixes) {
    & $GC storage ls "gs://$BUCKET/$p/" *> $null
    if ($LASTEXITCODE -ne 0) { Write-Host "gs://$BUCKET/$p/ is already empty"; continue }
    Invoke-Step "Delete gs://$BUCKET/$p/" { & $GC storage rm -r "gs://$BUCKET/$p/" --quiet }
}
Write-Host ""
Write-Host "12_reset_silver done. Next: .\infra\11_submit.ps1 (full replay)" -ForegroundColor Green
