param([int]$Repeats = 3, [string]$Label = 'bench', [string]$Project = 'ggm-sparkml-6672',
      [string]$InputRun = '.lab/runs/v0-real-a')
$ErrorActionPreference = 'Stop'
$flags = @('--conf','spark.eventLog.enabled=true','--conf','spark.eventLog.dir=file:/work/.lab/events')
New-Item -ItemType Directory -Force .lab/logs,.lab/events | Out-Null
for ($i = 1; $i -le $Repeats; $i++) {
    # Counterbalance order across repeats. Each run gets a fresh JVM with the same container limits.
    $variants = @('uncached','persisted')
    if ($i % 2 -eq 0) { [array]::Reverse($variants) }
    foreach ($variant in $variants) {
        $run = "$Label-$i-$variant"
        $option = @()
        if ($variant -eq 'uncached') { $option = @('--unoptimized') }
        docker compose -p $Project -f experiments/lab.compose.yaml run --rm --no-deps -T spark @flags `
            experiments/v2.py $InputRun ".lab/runs/$run" @option *> ".lab/logs/$run.log"
        if ($LASTEXITCODE -ne 0) { Get-Content ".lab/logs/$run.log" -Tail 30; exit 1 }
        Write-Output "$run complete"
    }
}
