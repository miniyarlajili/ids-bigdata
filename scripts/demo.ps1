# Démonstration guidée : le script lance tout, étape par étape.
# À chaque étape il affiche ce qu'il faut MONTRER et ce qu'il faut DIRE, puis attend la touche Entrée.
# Usage (depuis le dossier du projet) :
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1
# Avant : Docker Desktop démarré, puis scripts\demarrer_demo.ps1 (« TOUT EST PRET »).

Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PYTHONIOENCODING = "utf-8"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

function Etape($n, $titre) {
    Write-Host ""
    Write-Host ("=" * 78) -ForegroundColor Cyan
    Write-Host ("  ÉTAPE {0} - {1}" -f $n, $titre) -ForegroundColor Cyan
    Write-Host ("=" * 78) -ForegroundColor Cyan
}
function Montrer($t) { Write-Host "  MONTRER : $t" -ForegroundColor Green }
function Dire($t)    { Write-Host ""; Write-Host "  À DIRE :" -ForegroundColor Yellow; Write-Host $t -ForegroundColor Yellow; Write-Host "" }
function Pause-Demo($t = "Appuie sur Entrée pour passer à la suite") { Read-Host "  >> $t" | Out-Null }

# ---------------------------------------------------------------- vérification
$up = docker compose ps --status running --format "{{.Name}}"
if (@($up).Count -lt 8) {
    Write-Host "Les services ne sont pas tous démarrés : je lance scripts\demarrer_demo.ps1..." -ForegroundColor Yellow
    powershell -ExecutionPolicy Bypass -File scripts\demarrer_demo.ps1
}

# ---------------------------------------------------------------- 1. présentation
Etape 1 "Présentation du projet (2 min)"
docker compose ps --format "table {{.Name}}\t{{.Status}}"
Montrer "la liste ci-dessus : 8 services lancés par un seul fichier, docker-compose.yml"
Dire @"
  « Le problème : repérer une cyberattaque au milieu de millions de connexions réseau,
  en quelques secondes. Ma chaîne : le jeu de données CSE-CIC-IDS2018 est rejoué dans Kafka,
  Spark Streaming l'analyse par fenêtres de 10 secondes, les résultats vont dans
  Elasticsearch, Cassandra et Redis, et Kibana les affiche en direct.
  Avant cela, un traitement batch Spark a nettoyé tout l'historique. »
"@
Pause-Demo

# ---------------------------------------------------------------- 2. batch
Etape 2 "Traitement batch de l'historique (3 min)"
$r = Get-Content reports\rapport_nettoyage.json -Raw -Encoding UTF8 | ConvertFrom-Json
Write-Host ("  Lignes brutes            : {0:N0}" -f $r.rows_raw)
Write-Host ("  Flux propres             : {0:N0}" -f $r.rows_final)
Write-Host ("  Taille CSV -> Parquet    : {0:N1} Go -> {1:N1} Go" -f ($r.size_csv_mb / 1000), ($r.size_parquet_mb / 1000))
Write-Host ("  Durée du traitement      : {0:N0} min" -f ($r.duration_seconds.total / 60))
Write-Host "  Dossiers Parquet (un par jour) :"
Get-ChildItem data\processed\flows -Directory | ForEach-Object { Write-Host "     $($_.Name)" }
Start-Process (Resolve-Path reports\repartition_labels.png)
Start-Process (Resolve-Path reports\volume_par_jour.png)
Montrer "les chiffres ci-dessus et les 2 graphiques qui viennent de s'ouvrir"
Dire @"
  « 16,2 millions de lignes brutes. Spark retire les en-têtes répétés, les lignes invalides
  et 409 000 doublons : il reste 15,7 millions de flux. Le CSV de 6,9 Go devient un Parquet
  de 2 Go, 3,4 fois plus petit, rangé par jour. Le traitement dure 16 minutes, donc je ne le
  relance pas : je montre ses résultats. 85 % du trafic est normal, 15 % sont des attaques. »
"@
Pause-Demo

# ---------------------------------------------------------------- 3. détection
Etape 3 "Lancement de la détection en temps réel"
Write-Host "  Démarrage de Spark Streaming (environ 40 secondes)..."
docker compose exec -T spark-master pkill -f detect.py 2>$null | Out-Null
Start-Sleep 3
docker compose exec -d spark-master sh -c "spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --reset > /opt/project/logs/detect_demo.log 2>&1"
$pret = $false
foreach ($i in 1..40) {
    Start-Sleep 3; Write-Host "." -NoNewline
    if ((Test-Path logs\detect_demo.log) -and (Select-String -Path logs\detect_demo.log -Pattern "3 requ" -Quiet)) { $pret = $true; break }
}
Write-Host ""
if (-not $pret) { Write-Host "  La détection n'a pas démarré : regarder logs\detect_demo.log" -ForegroundColor Red; exit 1 }
Write-Host "  Détection démarrée." -ForegroundColor Green
# Une 2e fenêtre affiche en direct ce que fait Spark
Start-Process powershell -WorkingDirectory (Get-Location).Path -ArgumentList "-NoExit", "-Command", "`$host.UI.RawUI.WindowTitle='SPARK - detection en direct'; [Console]::OutputEncoding=[System.Text.Encoding]::UTF8; Get-Content logs\detect_demo.log -Encoding UTF8 -Wait | Where-Object { `$_ -match '^\[' }"
Start-Process "http://localhost:8080"
Start-Process "http://localhost:8090/ui/clusters/ids-local/all-topics/network-flows/messages"
Start-Process "http://localhost:5601/app/dashboards#/view/ids-dashboard"
Montrer "la fenêtre « SPARK » qui vient de s'ouvrir (connexion à Cassandra et Redis, 3 requêtes démarrées)"
Montrer "l'onglet Spark (localhost:8080) : 1 worker ALIVE, application IDS-streaming-detect RUNNING"
Dire @"
  « Spark lit Kafka en continu. Toutes les 5 secondes, il calcule sur les 10 dernières
  secondes des indicateurs par port et par adresse source, et les compare aux seuils du
  fichier detection_rules.yaml. Pour l'instant il n'y a pas de trafic : je vais en envoyer. »
"@
Pause-Demo "Mets l'onglet KIBANA à côté de cette fenêtre, puis appuie sur Entrée pour lancer l'attaque"

# ---------------------------------------------------------------- 4. attaque SSH
Etape 4 "Rejeu d'une attaque : force brute SSH du 14/02/2018 (1 min)"
Montrer "PENDANT le rejeu : Kibana (la courbe monte, les alertes BruteForce port 22 apparaissent)"
Montrer "la fenêtre SPARK : lignes « [ports] batch ... 3 alerte(s) »"
Montrer "ci-dessous : débit réel 1 000 flux/s (objectif du cahier des charges)"
Write-Host ""
python producer/producer.py --date 2018-02-14 --start-time 02:00 --limit 60000
Dire @"
  « Le producteur rejoue le vrai trafic du 14 février, à 1 000 flux par seconde.
  Dans une fenêtre de 10 secondes, Spark compte environ 5 000 connexions courtes vers le
  port 22 (SSH). Le seuil est 100 : c'est une attaque par force brute. L'alerte arrive 2 à 5
  secondes après les flux. La colonne attack_labels est le corrigé : SSH-Bruteforce. Les
  étiquettes ne servent jamais à détecter, seulement à vérifier. »
"@
Pause-Demo

# ---------------------------------------------------------------- 5. NoSQL
Etape 5 "Les bases NoSQL (2 min)"
Write-Host "  --- CASSANDRA : les 5 dernières alertes de force brute d'aujourd'hui" -ForegroundColor White
docker compose exec -T cassandra cqlsh -e "SELECT alert_time, dst_port, severity, metric_value, threshold FROM ids.alerts_by_type WHERE alert_type='BruteForce' AND day=toDate(now()) LIMIT 5"
Write-Host "  --- REDIS : compteurs d'alertes par type" -ForegroundColor White
docker compose exec -T redis redis-cli HGETALL ids:counters:alerts
Write-Host "  --- REDIS : seuils actifs" -ForegroundColor White
docker compose exec -T redis redis-cli HGETALL ids:thresholds
Write-Host "  --- ELASTICSEARCH : les 3 index" -ForegroundColor White
curl.exe -s "localhost:9200/_cat/indices/ids-*?v&h=index,docs.count,store.size"
Dire @"
  « Les mêmes alertes sont dans les trois bases, chacune pour un usage. Cassandra, base à
  colonnes, garde l'historique : une table par question. Redis, base clé-valeur en mémoire,
  garde l'état du moment : compteurs et seuils. Elasticsearch, base de documents, sert à la
  recherche et alimente Kibana. »
"@
Pause-Demo

# ---------------------------------------------------------------- 6. DDoS
Etape 6 "Deuxième attaque : DDoS HOIC du 21/02/2018 (1 min) - facultatif"
$rep = Read-Host "  >> Lancer le DDoS ? (Entrée = oui, N = non)"
if ($rep -notmatch '^[nN]') {
    Montrer "Kibana : alertes DDoS/DoS, port 80, gravité critical"
    python producer/producer.py --date 2018-02-21 --start-time 02:10 --limit 60000
    Dire @"
  « Autre règle : plus de 5 000 connexions vers le même port en 10 secondes, ou plus de
  50 000 paquets par seconde. Ici le port 80 est inondé : alerte DDoS, gravité critique. »
"@
    Pause-Demo
}

# ---------------------------------------------------------------- 7. évaluation
Etape 7 "Évaluation et conclusion (3 min)"
Write-Host "  --- Détection par type d'attaque (reports\evaluation_par_attaque.csv)" -ForegroundColor White
Import-Csv reports\evaluation_par_attaque.csv | Format-Table attaque, fenetres_attaquees, fenetres_detectees, taux_detection_flux, regles -AutoSize
$e = Get-Content reports\evaluation.json -Raw -Encoding UTF8 | ConvertFrom-Json
$f = $e.global.fenetres
$al = ($e.global.par_regle | Measure-Object alertes -Sum).Sum; $fa = ($e.global.par_regle | Measure-Object fausses -Sum).Sum
Write-Host ("  Alertes : {0} émises, {1} justes, {2} fausses - latence médiane des alertes : {3} s" -f $al, ($al - $fa), $fa, $e.latence_alertes.mediane_s)
$p = Get-Content reports\tolerance_pannes.json -Raw | ConvertFrom-Json
Write-Host ("  Test de panne   : {0:N0} flux comptés sur {1:N0} envoyés, reprise en {2} s" -f $p.flux_comptes_final, $p.flux_envoyes, $p.temps_de_reprise_rto_s)
Dire @"
  « J'ai rejoué 8 journées, 7,5 millions de flux, et comparé les alertes aux étiquettes.
  La force brute est détectée à 100 %. Les dénis de service sont détectés pendant leurs
  pics. Sur 262 alertes, 253 sont justes : 9 fausses alertes seulement. Les attaques lentes
  ou discrètes (web, infiltration) échappent aux seuils : c'est la limite des règles à
  seuils. La chaîne tient 5 000 flux par seconde sans perte, et
  après une panne brutale de Spark, aucun flux n'est perdu ni compté deux fois.
  La suite logique : ajouter un modèle de machine learning dans le même flux. »
"@
Write-Host "  FIN DE LA DÉMONSTRATION. La détection continue de tourner." -ForegroundColor Cyan
Write-Host "  Pour tout arrêter après la séance : docker compose down" -ForegroundColor Cyan
