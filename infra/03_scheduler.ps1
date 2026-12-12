# WP1 step 3: run the collector every 6 hours (UTC 00:10, 06:10, 12:10, 18:10). Safe to re-run.
. "$PSScriptRoot\config.ps1"

Invoke-Step "Allow $SA_NAME to start Cloud Run jobs" {
    & $GC projects add-iam-policy-binding $PROJECT `
        --member "serviceAccount:$SA" --role "roles/run.invoker" --condition None --quiet --format none
}

$URI = "https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/${JOB}:run"
$verb = "create"
if (Test-Step { & $GC scheduler jobs describe $SCHED --location $REGION --project $PROJECT }) { $verb = "update" }

Invoke-Step "Scheduler job $SCHED ($verb)" {
    & $GC scheduler jobs $verb http $SCHED --project $PROJECT --location $REGION `
        --schedule "10 0,6,12,18 * * *" --time-zone "Etc/UTC" `
        --http-method POST --uri $URI `
        --oauth-service-account-email $SA `
        --oauth-token-scope "https://www.googleapis.com/auth/cloud-platform"
}

Invoke-Step "Show scheduler state" {
    & $GC scheduler jobs describe $SCHED --location $REGION --project $PROJECT --format "value(state,schedule,timeZone)"
}
Write-Host ""
Write-Host "03_scheduler done. The line above should start with ENABLED." -ForegroundColor Green
