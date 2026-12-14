# Read each 500-member window separately. CPU is a percentage of one core and RSS is in MiB.
param([Parameter(Mandatory)][string[]]$Runs, [switch]$Capacity)
$ErrorActionPreference = 'Stop'
foreach ($dir in $Runs) {
  $samples = Import-Csv -LiteralPath (Join-Path $dir 'process.csv')
  $results = Get-Content -LiteralPath (Join-Path $dir 'results.jsonl') -Encoding UTF8 | ForEach-Object { $_ | ConvertFrom-Json }
  foreach ($r in $results) {
    if ($r.Kind -ne 'group' -or $r.Members -ne 500) { continue }
    if ($r.PayloadBytes -ne 192 -or $r.ActiveStart -ne 500 -or
        (!$Capacity -and ($r.Rate -ne 1 -or $r.GroupSenders -gt 1 -or $r.WarmupSeconds -ne 60 -or $r.WindowSeconds -ne 300))) {
      throw "Unexpected load in $dir round $($r.Round). Use -Capacity for a 500-member rate sweep."
    }
    $start = [DateTimeOffset]$r.StartedUTC
    $end = $start.AddSeconds($r.WindowSeconds)
    $fast = 0
    foreach ($bucket in $r.Push.histogram_ms.PSObject.Properties) {
      if ([int]$bucket.Name -lt 100) { $fast += $bucket.Value }
    }
    $row = [ordered]@{
      Run = Split-Path -Leaf $dir
      Senders = if ($r.GroupSenders) { $r.GroupSenders } else { 1 }
      Rate = $r.Rate
      ActualHz = [math]::Round($r.SendHz, 3)
      Seconds = $r.WindowSeconds
      Planned = $r.Planned
      Round = $r.Round
      Sent = $r.Sent
      Confirm = $r.Confirm.n
      Rejected = $r.Rejected
      DriverHeapMiB = [math]::Round($r.DriverHeapBytes / 1MB, 1)
      Devices = $r.ReachedDevices
      Coverage = $r.CoveragePct
      Within100 = if ($r.ExpectedDevices) { [math]::Round(100 * $fast / $r.ExpectedDevices, 3) } else { $null }
      Push50 = [math]::Round($r.Push.p50_ms, 1)
      Confirm95 = [math]::Round($r.Confirm.p95_ms, 1)
      Confirm99 = [math]::Round($r.Confirm.p99_ms, 1)
      Push95 = [math]::Round($r.Push.p95_ms, 1)
      Push99 = [math]::Round($r.Push.p99_ms, 1)
      Last95 = [math]::Round($r.LastPush.p95_ms, 1)
      Schedule99 = [math]::Round($r.Schedule.p99_ms, 2)
      Publish = $r.Redis.publish.Calls
      Evalsha = $r.Redis.evalsha.Calls
      PushTimeout = $r.PushTimeout
      ConfirmTimeout = $r.ConfirmTimeout
      Skipped = $r.Planned - $r.Sent
      SlowWindows = @($r.Windows | Where-Object { $_.Expected -gt 0 -and 100 * $_.Under100MS -lt 99 * $_.Expected }).Count
      Committed = $r.Integrity.Committed
      Matched = $r.Integrity.SyncMatched
      Missing = $r.Integrity.SyncMissing
      Duplicate = $r.Integrity.DuplicateRows
      SyncErrors = $r.Integrity.SyncErrors
      ActiveEnd = $r.ActiveEnd
      UnderTarget = ($r.Push.n -gt 0 -and $r.Push.n -eq $r.ReachedDevices -and $r.ExpectedDevices -eq 499 * $r.Sent -and $r.Sent -ge 0.99 * $r.Planned -and
        $r.Push.p99_ms -lt 100 -and $r.CoveragePct -ge 99.9 -and
        $r.ActiveEnd -eq 500 -and $r.Confirm.n -eq $r.Sent -and $r.Sent -eq $r.Integrity.Committed -and
        $r.Integrity.SyncMatched -eq $r.ExpectedDevices -and $r.Integrity.SyncErrors -eq 0 -and
        $r.Integrity.SyncMissing -eq 0 -and $r.Integrity.ConfirmWithoutRow -eq 0 -and $r.Integrity.CommitWithoutConfirm -eq 0 -and
        $r.Integrity.DuplicateRows -eq 0 -and $r.Integrity.PayloadMismatch -eq 0 -and
        $r.Integrity.OnlineSequenceMismatch -eq 0 -and $r.Anomalies -eq 0)
    }
    $window = $samples | Where-Object { [DateTimeOffset]$_.utc -ge $start -and [DateTimeOffset]$_.utc -lt $end }
    foreach ($p in ($window | Group-Object process)) {
      $first, $last = $p.Group[0], $p.Group[-1]
      $elapsed = ([DateTimeOffset]$last.utc - [DateTimeOffset]$first.utc).TotalSeconds
      if ($elapsed -gt 0) {
        $row[$p.Name + '_cpu'] = [math]::Round(100 * ([double]$last.cpu_seconds - [double]$first.cpu_seconds) / $elapsed, 2)
      }
      $row[$p.Name + '_rss'] = [math]::Round(($p.Group | Measure-Object rss_bytes -Maximum).Maximum / 1MB, 1)
    }
    [pscustomobject]$row
  }
}
