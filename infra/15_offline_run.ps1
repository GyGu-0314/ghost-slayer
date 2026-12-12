# Offline run: bronze -> silver (stream), check_silver, build_gold -- all server-side as ONE Dataproc workflow.
#   .\infra\15_offline_run.ps1                  # upload code + config, start the workflow, wait until the stream runs
#   .\infra\15_offline_run.ps1 -TimeoutHours 10 # hard cap for the whole workflow (default 14 h)
# The workflow creates its own cluster (ghost-wf-<suffix>, 1 master + 3 workers e2-standard-2, 70 GB pd-ssd),
# runs  stream -> check -> gold  in that order, and deletes the cluster when done, on failure, or at the cap.
# Nothing depends on this PC after the workflow has started: when the script prints SAFE TO SHUT DOWN you can
# close PowerShell and turn the computer off. The stream resumes from its checkpoint, so a failed run loses nothing.
# Later: .\infra\16_offline_status.ps1
param([int]$MaxFiles = 12, [int]$TimeoutHours = 14, [int]$WaitMinutes = 20)
. "$PSScriptRoot\config.ps1"
$CODE  = "gs://$BUCKET/code"
$BUILD = Join-Path $RepoRoot "build"
$STATE = Join-Path $BUILD "workflow_op.txt"        # line 1 = region, line 2 = operation id
$WF    = Join-Path $BUILD "offline_workflow.yaml"
New-Item -ItemType Directory -Force $BUILD | Out-Null

function Get-Op([string]$r, [string]$id) {
    $txt = & $GC dataproc operations describe $id --region $r --project $PROJECT --format json 2>$null | Out-String
    if ($LASTEXITCODE -ne 0 -or -not $txt.Trim()) { return $null }
    return ($txt | ConvertFrom-Json)
}

# 1. Never run two streams on the same checkpoint.
if (Test-Path $STATE) {
    $s = Get-Content $STATE
    $prev = Get-Op $s[0] $s[1]
    if ($prev -and -not $prev.done) {
        Write-Host "A workflow is still running ($($s[1]) in $($s[0])). Check it with .\infra\16_offline_status.ps1" -ForegroundColor Yellow
        exit 1
    }
}
# 2. A leftover ghost-spark cluster would use up the 8-vCPU quota.
foreach ($r in $DP_REGIONS) {
    if (Test-Step { & $GC dataproc clusters describe $CLUSTER --region $r --project $PROJECT }) {
        Write-Host "Cluster $CLUSTER is still up in $r. Run .\infra\13_cluster_down.ps1 first, then re-run this script." -ForegroundColor Red
        exit 1
    }
}

# 3. Code + config (same files as 11_submit.ps1 and 14_build_gold.ps1).
Invoke-Step "Build build/ghostbusters.zip" { python "$RepoRoot\scripts\make_code_zip.py" }
Invoke-Step "Upload code to $CODE/" {
    & $GC storage cp "$RepoRoot\build\ghostbusters.zip" `
        "$RepoRoot\src\ghostbusters\streaming\bronze_to_silver.py" `
        "$RepoRoot\src\ghostbusters\streaming\check_silver.py" `
        "$RepoRoot\src\ghostbusters\history\build_gold.py" `
        "$RepoRoot\config\evergreen_terms.txt" "$CODE/"
}
Invoke-Step "Upload config to $CODE/config/" {
    & $GC storage cp "$RepoRoot\config\city_to_state.csv" "$RepoRoot\config\title_rules.yaml" `
        "$RepoRoot\config\pay_laws.csv" "$CODE/config/"
}

# 4. Workflow definition (zoneUri '' = Dataproc Auto Zone).
$yaml = @"
jobs:
- stepId: stream
  pysparkJob:
    mainPythonFileUri: '$CODE/bronze_to_silver.py'
    pythonFileUris:
    - '$CODE/ghostbusters.zip'
    args:
    - '--root'
    - 'gs://$BUCKET'
    - '--evergreen-terms'
    - '$CODE/evergreen_terms.txt'
    - '--max-files'
    - '$MaxFiles'
- stepId: check
  prerequisiteStepIds:
  - stream
  pysparkJob:
    mainPythonFileUri: '$CODE/check_silver.py'
    pythonFileUris:
    - '$CODE/ghostbusters.zip'
    args:
    - '--root'
    - 'gs://$BUCKET'
- stepId: gold
  prerequisiteStepIds:
  - check
  pysparkJob:
    mainPythonFileUri: '$CODE/build_gold.py'
    pythonFileUris:
    - '$CODE/ghostbusters.zip'
    args:
    - '--root'
    - 'gs://$BUCKET'
    - '--config-dir'
    - '$CODE/config'
placement:
  managedCluster:
    clusterName: ghost-wf
    config:
      gceClusterConfig:
        zoneUri: ''
      masterConfig:
        numInstances: 1
        machineTypeUri: e2-standard-2
        diskConfig:
          bootDiskType: pd-ssd
          bootDiskSizeGb: 70
      workerConfig:
        numInstances: 3
        machineTypeUri: e2-standard-2
        diskConfig:
          bootDiskType: pd-ssd
          bootDiskSizeGb: 70
      softwareConfig:
        imageVersion: 2.2-debian12
dagTimeout: $($TimeoutHours * 3600)s
"@
[IO.File]::WriteAllText($WF, $yaml, (New-Object System.Text.UTF8Encoding $false))

# 5. Start it; if the cluster cannot be created in a region, try the next one.
foreach ($r in $DP_REGIONS) {
    Write-Host ""
    Write-Host "==> Region $r" -ForegroundColor Cyan
    & $GC compute networks subnets update default --region $r --project $PROJECT `
        --enable-private-ip-google-access --quiet
    if ($LASTEXITCODE -ne 0) { Write-Host "Could not prepare the subnet in $r; next region." -ForegroundColor Yellow; continue }

    $out = & $GC dataproc workflow-templates instantiate-from-file --file $WF --region $r --project $PROJECT --async 2>&1 | ForEach-Object { "$_" } | Out-String   # "$_": PS 5.1 shows stderr text as a red error otherwise
    Write-Host $out.Trim()
    $m = [regex]::Match($out, 'operations/([A-Za-z0-9_-]+)')
    if (-not $m.Success) { Write-Host "Could not start the workflow in $r; next region." -ForegroundColor Yellow; continue }
    $opId = $m.Groups[1].Value
    Set-Content $STATE @($r, $opId)
    Write-Host "Workflow started: operation $opId in $r (saved in build\workflow_op.txt)." -ForegroundColor Green
    Write-Host "Waiting for the cluster and the first job (usually 3-6 min)..." -ForegroundColor DarkGray

    $deadline = (Get-Date).AddMinutes($WaitMinutes)
    $nextRegion = $false
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 20
        $j = Get-Op $r $opId
        if (-not $j) { continue }
        $nodes = @($j.metadata.graph.nodes) | Where-Object { $_ }
        $st = $nodes | Where-Object { $_.stepId -eq "stream" }
        if ($st -and $st.state -in @("RUNNING", "COMPLETED")) {
            Write-Host ""
            Write-Host "Stream job $($st.jobId) is $($st.state) on cluster $($j.metadata.clusterName)." -ForegroundColor Green
            Write-Host "SAFE TO SHUT DOWN. Expected: stream 6-9 h, then check + gold 1-2 h; the cluster deletes itself." -ForegroundColor Green
            Write-Host "Later: .\infra\16_offline_status.ps1" -ForegroundColor Green
            exit 0
        }
        if ($j.done) {
            $msg = if ($j.error) { $j.error.message } else { "(no message)" }
            Write-Host "Workflow ended early: $msg" -ForegroundColor Red
            if (-not ($nodes | Where-Object { $_.jobId })) { $nextRegion = $true; break }   # cluster never came up
            Write-Host "Run .\infra\16_offline_status.ps1 for details and send the output to Claude." -ForegroundColor Red
            exit 1
        }
        Write-Host ("  {0}  workflow {1}" -f (Get-Date -Format "HH:mm:ss"), $j.metadata.state)
    }
    if ($nextRegion) { Remove-Item $STATE -ErrorAction SilentlyContinue; continue }
    Write-Host ""
    Write-Host "The workflow is running on Google's side but the stream had not started after $WaitMinutes min." -ForegroundColor Yellow
    Write-Host "It is safe to shut down anyway; check later with .\infra\16_offline_status.ps1" -ForegroundColor Yellow
    exit 0
}
Write-Host "FAILED: no region in [$($DP_REGIONS -join ', ')] could start the workflow. Send the errors above to Claude." -ForegroundColor Red
exit 1
