# Status of the workflow started by 15_offline_run.ps1 (reads build\workflow_op.txt).
#   .\infra\16_offline_status.ps1            # step states; while running, the last lines of the stream log
#   .\infra\16_offline_status.ps1 -Tail 120  # more log lines
# When the workflow is done it prints the end of the check_silver and build_gold output: send that to Claude.
param([int]$Tail = 60)
. "$PSScriptRoot\config.ps1"
$STATE = Join-Path $RepoRoot "build\workflow_op.txt"
if (-not (Test-Path $STATE)) { Write-Host "No workflow recorded (build\workflow_op.txt missing). Run .\infra\15_offline_run.ps1" -ForegroundColor Yellow; exit 1 }
$s = Get-Content $STATE
$r = $s[0]; $opId = $s[1]

$txt = & $GC dataproc operations describe $opId --region $r --project $PROJECT --format json | Out-String
if ($LASTEXITCODE -ne 0) { Write-Host "Could not read operation $opId in $r (gcloud login expired? run: gcloud auth login)" -ForegroundColor Red; exit 1 }
$j = $txt | ConvertFrom-Json
$m = $j.metadata

function Show-Log([string]$jobId, [int]$n) {
    $uri = & $GC dataproc jobs describe $jobId --region $r --project $PROJECT --format "value(driverOutputResourceUri)" 2>$null
    if (-not $uri) { Write-Host "  (no driver output yet)"; return }
    & $GC storage cat "$uri.*" 2>$null | Select-Object -Last $n
}

Write-Host ""
Write-Host "Workflow $opId in $r : $($m.state)   cluster $($m.clusterName)" -ForegroundColor Cyan
Write-Host "  started $($m.startTime)   ended $($m.endTime)"
foreach ($nd in @($m.graph.nodes) | Where-Object { $_ }) {
    $line = "  {0,-7} {1,-10} {2}" -f $nd.stepId, $nd.state, $nd.jobId
    if ($nd.error) { $line += "   ERROR: $($nd.error)" }
    Write-Host $line
}
if ($j.error) { Write-Host "  workflow error: $($j.error.message)" -ForegroundColor Red }

$byStep = @{}
foreach ($nd in @($m.graph.nodes) | Where-Object { $_ }) { $byStep[$nd.stepId] = $nd }

if (-not $j.done) {
    $run = @($m.graph.nodes) | Where-Object { $_ -and $_.state -eq "RUNNING" } | Select-Object -First 1
    if ($run) {
        Write-Host ""
        Write-Host "== last lines of $($run.stepId) ($($run.jobId))" -ForegroundColor Cyan
        Show-Log $run.jobId ([Math]::Min($Tail, 15))
    }
    Write-Host ""
    Write-Host "Still running. Check again later." -ForegroundColor Yellow
    exit 0
}

foreach ($step in @("stream", "check", "gold")) {
    $nd = $byStep[$step]
    if (-not $nd -or -not $nd.jobId) { continue }
    $n = if ($step -eq "stream") { 15 } else { $Tail }
    Write-Host ""
    Write-Host "== $step ($($nd.jobId), $($nd.state)) - last $n lines" -ForegroundColor Cyan
    Show-Log $nd.jobId $n
}
Write-Host ""
if (($byStep.Values | Where-Object { $_.state -ne "COMPLETED" }).Count -eq 0 -and -not $j.error) {
    Write-Host "All three steps COMPLETED. Send this whole output to Claude." -ForegroundColor Green
} else {
    Write-Host "Something did not finish. Send this whole output to Claude." -ForegroundColor Red
}
