# Shared settings for infra/*.ps1. Values come from the repo's .env (never commit .env).
# Usage inside a script:  . "$PSScriptRoot\config.ps1"
$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$EnvFile = Join-Path $RepoRoot ".env"
if (-not (Test-Path $EnvFile)) {
    Write-Host "ERROR: .env not found at $EnvFile . Copy .env.example to .env and fill it in." -ForegroundColor Red
    exit 1
}
$DotEnv = @{}
foreach ($line in (Get-Content $EnvFile -Encoding UTF8)) {
    $t = $line.Trim()
    if ($t -and -not $t.StartsWith("#") -and $t.Contains("=")) {
        $i = $t.IndexOf("=")
        $DotEnv[$t.Substring(0, $i).Trim()] = $t.Substring($i + 1).Trim().Trim('"')
    }
}
function Get-Setting([string]$Key, [string]$Default = "") {
    $v = $DotEnv[$Key]
    if ($v) { return $v }
    if ($Default) { return $Default }
    Write-Host "ERROR: $Key is missing in .env" -ForegroundColor Red
    exit 1
}

$PROJECT  = Get-Setting "GCP_PROJECT"
$REGION   = Get-Setting "GCP_REGION" "us-central1"
$BUCKET   = Get-Setting "BUCKET"
$EMAIL    = Get-Setting "CONTACT_EMAIL"
$SA_NAME  = "ghost-collector"
$SA       = "$SA_NAME@$PROJECT.iam.gserviceaccount.com"
$JOB      = "ghost-collector"
$SCHED    = "ghost-collector-6h"
$GC       = "gcloud.cmd"   # call the .cmd shim so exit codes are reliable
# Dataproc: regions tried in this order (first one with capacity wins). The bucket stays in $REGION;
# a cluster elsewhere reads it across regions (~$0.02/GB, a few dollars over the whole project).
$DP_REGIONS = (Get-Setting "DATAPROC_REGIONS" "us-east1,us-east4,us-central1").Split(",") | ForEach-Object { $_.Trim() }
$CLUSTER  = "ghost-spark"
$CLUSTER_STATE = Join-Path $RepoRoot "build\cluster_region.txt"   # region of the running cluster

# Run a gcloud command; stop the script if it fails.
function Invoke-Step([string]$Desc, [scriptblock]$Block) {
    Write-Host ""
    Write-Host "==> $Desc" -ForegroundColor Cyan
    & $Block
    if ($LASTEXITCODE -ne 0) {
        Write-Host "FAILED: $Desc (exit code $LASTEXITCODE). Copy the error above and send it to Claude." -ForegroundColor Red
        exit 1
    }
}

# True if the command succeeds (used for "does it already exist?" checks). Output is hidden.
function Test-Step([scriptblock]$Block) {
    & $Block *> $null
    return ($LASTEXITCODE -eq 0)
}

Write-Host "project=$PROJECT region=$REGION bucket=gs://$BUCKET sa=$SA" -ForegroundColor DarkGray
