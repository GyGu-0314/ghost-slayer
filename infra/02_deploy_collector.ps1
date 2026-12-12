# WP1 step 2: build the image from the repo's Dockerfile and deploy the Cloud Run job.
# Takes 3-6 minutes the first time. Safe to re-run (re-deploys the latest code).
. "$PSScriptRoot\config.ps1"

Invoke-Step "Deploy Cloud Run job $JOB (Cloud Build runs remotely)" {
    & $GC run jobs deploy $JOB --source $RepoRoot --project $PROJECT --region $REGION `
        --tasks 3 --parallelism 3 --max-retries 1 --task-timeout 3600s `
        --cpu 1 --memory 4Gi --service-account $SA `
        --set-env-vars "BUCKET=$BUCKET,CONTACT_EMAIL=$EMAIL" --quiet
}

Write-Host ""
Write-Host "02_deploy done. To run one full snapshot now (20-40 min):" -ForegroundColor Green
Write-Host "  gcloud run jobs execute $JOB --region $REGION --wait"
