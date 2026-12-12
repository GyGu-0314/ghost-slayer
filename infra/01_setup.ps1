# WP1 step 1: enable APIs, create bucket + service account, upload the registry seed.
# Run from anywhere:  & "<repo>\infra\01_setup.ps1"     Safe to re-run.
. "$PSScriptRoot\config.ps1"

Invoke-Step "Set default project" { & $GC config set project $PROJECT }

Invoke-Step "Enable APIs (takes 1-2 minutes)" {
    & $GC services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com `
        cloudscheduler.googleapis.com dataproc.googleapis.com storage.googleapis.com iam.googleapis.com `
        --project $PROJECT
}

if (Test-Step { & $GC storage buckets describe "gs://$BUCKET" --project $PROJECT }) {
    Write-Host "bucket gs://$BUCKET already exists" -ForegroundColor Green
} else {
    Invoke-Step "Create bucket gs://$BUCKET" {
        & $GC storage buckets create "gs://$BUCKET" --project $PROJECT --location $REGION `
            --uniform-bucket-level-access --public-access-prevention
    }
}

if (Test-Step { & $GC iam service-accounts describe $SA --project $PROJECT }) {
    Write-Host "service account $SA already exists" -ForegroundColor Green
} else {
    Invoke-Step "Create service account $SA_NAME" {
        & $GC iam service-accounts create $SA_NAME --project $PROJECT --display-name "Ghost Slayer collector"
    }
    Write-Host "waiting 15s for the new service account to propagate..."
    Start-Sleep -Seconds 15
}

Invoke-Step "Grant the collector write access to the bucket" {
    & $GC storage buckets add-iam-policy-binding "gs://$BUCKET" `
        --member "serviceAccount:$SA" --role "roles/storage.objectAdmin" --quiet
}

# Source deploys build with the Compute Engine default service account; give it the builder role.
$PNUM = (& $GC projects describe $PROJECT --format "value(projectNumber)").Trim()
if (-not $PNUM) { Write-Host "FAILED: could not read project number" -ForegroundColor Red; exit 1 }
$BUILD_SA = "$PNUM-compute@developer.gserviceaccount.com"
Invoke-Step "Grant Cloud Run builder role to $BUILD_SA" {
    & $GC projects add-iam-policy-binding $PROJECT `
        --member "serviceAccount:$BUILD_SA" --role "roles/run.builder" --condition None --quiet --format none
}

Invoke-Step "Upload registry seed" {
    & $GC storage cp (Join-Path $RepoRoot "config\registry\seed_boards.csv") "gs://$BUCKET/registry/seed_boards.csv"
}

Write-Host ""
Write-Host "01_setup done. Next: infra\02_deploy_collector.ps1" -ForegroundColor Green
