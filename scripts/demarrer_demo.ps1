# Prepare la demonstration : arrete les autres projets Docker, demarre tous les services,
# attend qu'ils soient prets et affiche les adresses a ouvrir.
# Usage (depuis le dossier du projet) :
#   powershell -ExecutionPolicy Bypass -File scripts\demarrer_demo.ps1
# (pas d'accents dans ce fichier : PowerShell 5.1 les affiche mal)

Set-Location (Split-Path $PSScriptRoot -Parent)

Write-Host "1/5  Arret des autres projets Docker (memoire et ports)..." -ForegroundColor Cyan
foreach ($c in "repair_odoo", "repair_db", "bigdata-neuf-2026-kibana-1", "bigdata-neuf-2026-elasticsearch-1", "rabbitmq") {
    docker stop $c 2>$null | Out-Null
}

Write-Host "2/5  Demarrage des services du projet..." -ForegroundColor Cyan
docker compose up -d
if ($LASTEXITCODE -ne 0) { Write-Host "ECHEC : Docker Desktop est-il demarre ?" -ForegroundColor Red; exit 1 }

function Wait-Until($name, [scriptblock]$test, $maxSeconds = 240) {
    Write-Host ("     attente de {0}..." -f $name) -NoNewline
    $t = 0
    while ($t -lt $maxSeconds) {
        $ok = $false
        try { $ok = [bool](& $test) } catch { $ok = $false }
        if ($ok) { Write-Host " pret" -ForegroundColor Green; return $true }
        Start-Sleep 5; $t += 5; Write-Host "." -NoNewline
    }
    Write-Host " PAS PRET apres $maxSeconds s" -ForegroundColor Red
    return $false
}

Write-Host "3/5  Attente des services (2 a 3 minutes)..." -ForegroundColor Cyan
$all = $true
$all = (Wait-Until "Elasticsearch" { (curl.exe -s -m 5 "http://localhost:9200/_cluster/health") -match '"status":"(green|yellow)"' }) -and $all
$all = (Wait-Until "Cassandra" { (docker inspect -f "{{.State.Health.Status}}" cassandra) -eq "healthy" }) -and $all
$all = (Wait-Until "Kafka" { (docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list) -match "network-flows" }) -and $all
$all = (Wait-Until "Spark (1 worker)" { (curl.exe -s -m 5 "http://localhost:8080/json/") -match '"aliveworkers" : 1' }) -and $all
$all = (Wait-Until "Kibana" { (curl.exe -s -m 5 -o NUL -w "%{http_code}" "http://localhost:5601/api/status") -eq "200" }) -and $all
$all = (Wait-Until "Redis" { (docker compose exec -T redis redis-cli PING) -eq "PONG" }) -and $all

Write-Host "4/5  Tables Cassandra et tableau de bord Kibana..." -ForegroundColor Cyan
docker compose exec -T cassandra cqlsh -f /schema/schema.cql | Out-Null     # sans effet si les tables existent
$dash = curl.exe -s -m 10 "http://localhost:5601/api/saved_objects/_find?type=dashboard&fields=title" -H "kbn-xsrf: true"
if ($dash -notmatch "IDS - Supervision") { python kibana/build_dashboard.py }
else { Write-Host "     tableau de bord deja present" }

Write-Host "5/5  Etat des conteneurs :" -ForegroundColor Cyan
docker compose ps --format "table {{.Name}}\t{{.Status}}"

Write-Host ""
if ($all) { Write-Host "TOUT EST PRET." -ForegroundColor Green } else { Write-Host "Un service n'est pas pret : relancer ce script dans 1 minute." -ForegroundColor Yellow }
Write-Host @"

Onglets a ouvrir dans le navigateur :
  Spark      http://localhost:8080
  Kafka UI   http://localhost:8090
  Kibana     http://localhost:5601   (Dashboards > IDS - Supervision en temps reel)

Terminal 1 - lancer la detection (la laisser tourner) :
  docker compose exec spark-master spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --reset

Terminal 2 - rejouer une attaque (quand le terminal 1 affiche "3 requetes demarrees") :
  python producer/producer.py --date 2018-02-14 --start-time 02:00 --limit 60000
"@
