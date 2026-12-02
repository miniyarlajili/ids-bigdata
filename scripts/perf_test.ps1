# Test de performance : rejoue 90 secondes de trafic à plusieurs débits et mesure,
# pour chacun, le débit traité par Spark et la latence (résultats : reports/performance.json).
# Usage : powershell -ExecutionPolicy Bypass -File scripts\perf_test.ps1 [-Rates 1000,2000,5000]
param([int[]]$Rates = @(1000, 2000, 5000, 10000), [int]$Seconds = 90)

function Now { (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ") }

foreach ($rate in $Rates) {
    Write-Host "=== $rate flux/s ==="
    # La détection est relancée avec des seuils mis à l'échelle du débit (--replay-rate)
    docker compose exec -T spark-master pkill -f detect.py 2>$null
    Start-Sleep 5
    docker compose exec -d spark-master sh -c "spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --replay-rate $rate > /opt/project/logs/detect_perf_$rate.log 2>&1"
    Start-Sleep 45                                   # démarrage de Spark
    $limit = $rate * $Seconds
    $start = Now
    python producer/producer.py --rate $rate --date 2018-02-14 --start-time 02:00 --limit $limit | Select-Object -Last 1
    Start-Sleep 40                                   # Spark termine les dernières fenêtres
    python evaluation/perf.py --from $start --to (Now) --label "$rate flux/s" --sent $limit --append reports/performance.json
}
