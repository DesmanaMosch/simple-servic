$base = "http://localhost:18081"
$rnd = New-Object System.Random 42
$tp = 0; $fn = 0; $fp = 0; $tn = 0
for ($i = 1; $i -le 300; $i++) {
    $isOutlier = ($i -gt 30) -and ($i % 40 -eq 0)
    if ($isOutlier) { $cpu = 90 + $rnd.Next(0, 6) } else { $cpu = 50 + $rnd.Next(-3, 4) }
    $body = @{timestamp = $i; cpu = $cpu; rps = 100} | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "$base/metrics" -ContentType 'application/json' -Body $body | Out-Null
    Start-Sleep -Milliseconds 40
    $r = Invoke-RestMethod "$base/analyze"
    if ($i -le 30) { continue }   # первые 30 значений - прогрев окна, не считаем
    if ($isOutlier -and $r.anomaly) { $tp++ }
    elseif ($isOutlier) { $fn++ }
    elseif ($r.anomaly) { $fp++ }
    else { $tn++ }
}
"Выбросов найдено: $tp из $($tp + $fn)"
"Ложных срабатываний: $fp из $($fp + $tn)"
"Общая точность: " + [math]::Round(100 * ($tp + $tn) / ($tp + $tn + $fp + $fn), 1) + "%"