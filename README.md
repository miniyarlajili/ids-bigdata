# Analyse Big Data pour la détection en temps réel des cyberattaques dans les réseaux informatiques

Pipeline : **CSE-CIC-IDS2018 → Kafka → Spark Structured Streaming → Cassandra + Redis + Elasticsearch → Kibana**,
avec un traitement batch Spark de l'historique (nettoyage, Parquet, statistiques, calibrage des seuils)
et une évaluation chiffrée (détection, fausses alertes, débit, latence, reprise après panne).

| Brique | Rôle |
|---|---|
| Kafka | Ingestion du trafic (`network-flows`) et diffusion des alertes (`ids-alerts`) |
| Spark | Batch (historique) et Structured Streaming (détection sur fenêtres de 10 s) |
| **Cassandra** (NoSQL colonnes) | Historique : métriques par fenêtre, alertes — `config/cassandra/schema.cql` |
| **Redis** (NoSQL clé-valeur) | État temps réel : dernières alertes, compteurs, seuils actifs, anti-doublons |
| Elasticsearch + Kibana | Recherche des alertes et tableau de bord en direct |

## Structure du projet

```
ids-bigdata/
├── docker-compose.yml             # tout l'environnement en une commande
├── config/
│   ├── detection_rules.yaml       # seuils des règles (modifiables sans toucher au code)
│   └── cassandra/schema.cql       # tables Cassandra
├── spark/
│   ├── Dockerfile                 # image Spark 3.5.3 + connecteur Kafka + clients ES/Cassandra/Redis
│   ├── batch/clean_and_stats.py   # nettoyage + Parquet + statistiques
│   ├── batch/train_model.py       # entraînement du modèle de Machine Learning (forêt aléatoire)
│   └── streaming/detect.py        # détection temps réel (Kafka → règles + modèle ML → ES, Cassandra, Redis, Kafka)
├── models/rf_flows/               # modèle entraîné (chargé par la détection)
├── producer/
│   ├── producer.py                # rejeu du trafic dans Kafka (débit réglable)
│   └── synthetic_scan.py          # scan de ports synthétique (absent du jeu de données)
├── evaluation/
│   ├── run_campaign.py            # rejoue plusieurs journées et note les horaires
│   ├── evaluate.py                # taux de détection, fausses alertes, précision par attaque
│   ├── perf.py                    # débit et latence d'un rejeu
│   └── fault_test.py              # panne de Spark en plein rejeu, puis reprise
├── kibana/                        # tableau de bord (build_dashboard.py + dashboard.ndjson)
├── scripts/                       # téléchargement, test de performance, statistiques vers Cassandra
├── reports/                       # statistiques, graphiques et résultats d'évaluation
├── docs/                          # GUIDE_PROJET.md (explications), DEMO.md (soutenance)
├── rapport/                       # rapport LaTeX
└── data/                          # CSV bruts et Parquet (non versionnés)
```

## Avancement

| Étape | Contenu | État |
|---|---|---|
| 1. Conception | Architecture, justification des choix, modélisation des données | ✅ |
| 2. Déploiement | Batch Spark : nettoyage, Parquet, statistiques (15,7 M de flux) | ✅ |
| 2. Déploiement | Producteur Kafka (rejeu chronologique, débit réglable) | ✅ |
| 2. Déploiement | Spark Structured Streaming : règles DDoS/DoS, force brute, scan de ports | ✅ |
| 2. Déploiement | Tableau de bord Kibana | ✅ |
| 3. Intégration NoSQL | Cassandra (historique) et Redis (état temps réel) écrits par le streaming | ✅ |
| 4. Tests | Évaluation de la détection, performance (débit, latence), reprise après panne | ✅ résultats dans `reports/` |
| 5. Machine Learning | Forêt aléatoire Spark MLlib entraînée en batch, appliquée en temps réel en complément des règles | ✅ étape 13 |

Pour comprendre le projet pas à pas : **[docs/GUIDE_PROJET.md](docs/GUIDE_PROJET.md)**.
Pour la soutenance : **[docs/DEMO.md](docs/DEMO.md)**.

---

# Guide pas à pas — séance 1

## Étape 0 — Prérequis (15 min)

- **Docker Desktop** installé et lancé. Dans *Settings → Resources*, donner **au moins 6 Go de RAM**.
- **Git** et un compte **GitHub**.
- **Python 3.10+** (pour le producteur Kafka uniquement).
- ~5 Go d'espace disque libre.

Vérifier :
```bash
docker --version
docker compose version
git --version
python --version
```

## Étape 1 — Créer le dépôt GitHub (10 min)

1. Sur GitHub : *New repository* → nom `ids-bigdata` → *Create* (sans README).
2. Dans le dossier du projet :
```bash
git init
git add .
git commit -m "Initialisation : structure du projet, docker-compose, script batch Spark"
git branch -M main
git remote add origin https://github.com/<ton-compte>/ids-bigdata.git
git push -u origin main
```

## Étape 2 — Télécharger un échantillon du dataset (10–20 min)

On développe d'abord sur **un seul jour** (mercredi 14/02/2018, ~1 million de flux, attaques
FTP-BruteForce et SSH-Bruteforce). Le volume complet viendra quand le pipeline sera stable.

**Linux / macOS / Git Bash :**
```bash
bash scripts/download_sample.sh
```

**Windows PowerShell :**
```powershell
mkdir data\raw -Force
curl.exe -L -o data\raw\Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv "https://cse-cic-ids2018.s3.ca-central-1.amazonaws.com/Processed%20Traffic%20Data%20for%20ML%20Algorithms/Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv"
```

### Jeu complet (10 jours, ~16 millions de flux, ~6,5 Go)

Une fois le pipeline validé sur un jour, télécharger **tous** les fichiers. Le script lit la
liste directement dans le bucket S3, vérifie l'espace disque (taille + 10 Go de marge) et
reprend là où il s'est arrêté si on le relance :
```powershell
powershell -ExecutionPolicy Bypass -File scripts\download_all.ps1
```
Puis relancer l'étape 4 : Spark traite alors les 10 fichiers d'un coup (compter 15 à 40 min
selon la machine). Le rapport `reports/rapport_nettoyage.json` donne les tailles CSV et Parquet
et les durées de chaque phase.

Si le téléchargement échoue : le même fichier existe sur Kaggle (dataset « IDS 2018 Intrusion CSVs
(CSE-CIC-IDS2018) »). Le déposer dans `data/raw/`.

Liste des fichiers disponibles : `aws s3 ls --no-sign-request "s3://cse-cic-ids2018/Processed Traffic Data for ML Algorithms/"`

## Étape 3 — Lancer Spark avec Docker (10 min)

```bash
docker compose build spark-master
docker compose up -d spark-master spark-worker
docker compose ps
```

Ouvrir **http://localhost:8080** : l'interface du master Spark doit afficher **1 worker** (ALIVE).
📸 *Capture d'écran pour l'enseignante.*

## Étape 4 — Exécuter le traitement batch (5 min pour 1 jour, 30 à 60 min pour les 10 jours)

```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --driver-memory 1g --executor-memory 2500m \
  spark/batch/clean_and_stats.py \
  --input data/raw --output data/processed/flows --reports reports
```
(Sous PowerShell, tout écrire sur une seule ligne sans les `\`.)

Pendant le calcul, ouvrir **http://localhost:4040** pour voir les jobs et les étapes Spark.
📸 *Capture d'écran.*

Arrêter Cassandra et Redis avant (`docker compose stop cassandra redis`) : l'executor utilise 2,5 Go.

**Peu d'espace disque ?** Ajouter `--delete-raw` : chaque CSV est supprimé dès sa conversion en
Parquet (environ 3 fois plus petit), l'espace libre augmente au fil du traitement. Les CSV restent
re-téléchargeables avec `scripts\download_all.ps1`. Si le traitement est interrompu, relancer la même
commande : les fichiers déjà convertis ne sont pas refaits.

Le script travaille en 4 phases, pour ne jamais trier les 16 millions de flux d'un coup :
1. **A. Conversion** : chaque CSV de `data/raw/` est typé et écrit en Parquet de travail, fichier par fichier, sans tri ;
2. **B. Bilan** : en-têtes répétés, valeurs vides/NaN/infinies et colonnes constantes sont comptés ;
3. **C. Doublons** : supprimés jour par jour (deux flux identiques ont le même horodatage, donc le même jour),
   puis écriture en **Parquet partitionné par jour** dans `data/processed/flows/` ;
4. **D. Statistiques**, dans `reports/` :
   - `rapport_nettoyage.json` : nombre de lignes à chaque étape, colonnes supprimées, durée ;
   - `volume_par_jour.csv/.png`, `repartition_labels.csv/.png`, `top_ports.csv/.png`, `top_ports_attaques.csv`.

Les flux dont l'horodatage sort de la période de capture (ex. 1970) sont rejetés.
Pour recalculer seulement les statistiques à partir du Parquet propre (sans les CSV) :
`spark-submit --master spark://spark-master:7077 spark/batch/clean_and_stats.py --stats-only`

Comparer la taille CSV vs Parquet (argument « Big Data » pour le rapport) :
```bash
du -sh data/raw data/processed/flows
```

## Étape 5 — Versionner les résultats

```bash
git add reports/ README.md
git commit -m "Phase 1 : nettoyage batch Spark, export Parquet et statistiques"
git push
```

## Étape 6 (bonus) — Rejouer le trafic dans Kafka

```bash
docker compose up -d kafka kafka-ui
pip install -r requirements.txt
python producer/producer.py --rate 1000 --limit 60000
```
Ouvrir **http://localhost:8090** → *Topics* → `network-flows` → *Messages* : les flux arrivent en direct.
📸 *Capture d'écran.*

Le débit réel s'affiche toutes les 5 secondes (objectif du cahier des charges : ≥ 1 000 flux/s).

## Étape 7 — Démarrer les bases NoSQL (Cassandra + Redis)

```bash
docker compose up -d cassandra redis
docker compose ps            # attendre que cassandra soit "healthy" (1 à 2 min)
```

Créer le schéma Cassandra (keyspace `ids` et ses 4 tables) :
```bash
docker compose exec cassandra cqlsh -f /schema/schema.cql
docker compose exec cassandra cqlsh -e "DESCRIBE TABLES" -k ids
```

Tester Redis :
```bash
docker compose exec redis redis-cli PING                 # réponse : PONG
docker compose exec redis redis-cli HSET ids:thresholds brute_force 50
docker compose exec redis redis-cli HGETALL ids:thresholds
```
📸 *Captures d'écran : les tables Cassandra et la réponse de Redis.*

## Étape 8 — Détection en temps réel (Spark Structured Streaming)

Démarrer la chaîne :
```bash
docker compose up -d kafka kafka-init spark-master spark-worker elasticsearch kibana cassandra redis
```
Cassandra et Redis sont facultatifs : s'ils sont arrêtés (manque de mémoire), la détection
l'indique au démarrage et continue avec Elasticsearch seul. La première fois, créer le schéma
Cassandra (étape 7).
`kafka-init` crée les topics `network-flows` (3 partitions) et `ids-alerts`, puis s'arrête.

Lancer la détection (terminal 1, elle tourne en continu, Ctrl+C pour l'arrêter) :
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py
```
- `--sink console` : affiche les alertes au lieu de les envoyer à Elasticsearch (test rapide) ;
- `--reset` : efface les checkpoints (repartir de zéro) ; sans cette option, Spark reprend
  exactement là où il s'était arrêté (aucun flux perdu ni compté deux fois) ;
- `--no-nosql` : n'écrit pas dans Cassandra ni Redis ;
- `--replay-rate 2000` : adapte les seuils à un rejeu à 2 000 flux/s.

Rejouer du trafic (terminal 2). `--start-time` démarre juste avant une attaque :

| Attaque | Commande |
|---|---|
| SSH-Bruteforce | `python producer/producer.py --date 2018-02-14 --start-time 02:00 --limit 60000` |
| FTP-BruteForce | `python producer/producer.py --date 2018-02-14 --start-time 10:32 --limit 40000` |
| DoS Hulk | `python producer/producer.py --date 2018-02-16 --start-time 01:44 --limit 40000` |
| DDoS HOIC | `python producer/producer.py --date 2018-02-21 --start-time 02:10 --limit 60000` |
| DDoS LOIC-HTTP | `python producer/producer.py --date 2018-02-20 --start-time 10:00 --limit 60000` |

Les résultats arrivent dans 3 index Elasticsearch :
- `ids-traffic` : trafic global seconde par seconde (flux, paquets, latence) ;
- `ids-ports` : indicateurs par fenêtre de 10 s et par port (ports les plus actifs, ports attaqués) ;
- `ids-alerts` : alertes (type, gravité, fenêtre, valeur mesurée, seuil, latence).

Vérifier : `curl "localhost:9200/_cat/indices/ids-*?v"`

Les seuils sont dans `config/detection_rules.yaml` (calibrés pour 1 000 flux/s). Pour rejouer plus vite,
changer `replay_rate` : les seuils sont mis à l'échelle automatiquement.

Les mêmes résultats sont écrits dans les bases NoSQL :
```bash
# Cassandra : historique (une table par question)
docker compose exec cassandra cqlsh -e "SELECT alert_time, dst_port, severity, metric_value, threshold FROM ids.alerts_by_type WHERE alert_type='BruteForce' AND day=toDate(now()) LIMIT 5"
docker compose exec cassandra cqlsh -e "SELECT window_start, flows, packets FROM ids.traffic_by_window WHERE day=toDate(now()) LIMIT 5"
# Redis : état temps réel
docker compose exec redis redis-cli HGETALL ids:counters:alerts     # nombre d'alertes par type
docker compose exec redis redis-cli HGETALL ids:traffic:current     # dernière seconde de trafic
docker compose exec redis redis-cli LRANGE ids:alerts:latest 0 0    # dernière alerte (JSON)
docker compose exec redis redis-cli HGETALL ids:thresholds          # seuils actifs
```
Chaque nouvelle alerte est aussi publiée dans le topic Kafka `ids-alerts` (visible dans Kafka UI).

**Mémoire** : Docker Desktop dispose d'environ 6 Go. Arrêter les autres projets Elasticsearch/Kibana
avant de lancer celui-ci.

## Étape 9 — Tableau de bord Kibana

```bash
python kibana/build_dashboard.py
```
Le script génère `kibana/dashboard.ndjson` et l'importe. Ouvrir ensuite
**http://localhost:5601** → *Dashboards* → « IDS - Supervision en temps réel » (rafraîchi toutes les 5 s).

## Étape 10 — Tester le scan de ports (trafic synthétique)

Le jeu de données ne contient aucun scan de ports étiqueté. Pendant un rejeu de trafic normal,
lancer dans un autre terminal :
```bash
python producer/producer.py --date 2018-02-14 --start-time 05:00 --limit 60000
python producer/synthetic_scan.py --ports 1000 --rate 100
```
Une alerte `PortScan` apparaît pour l'adresse source `172.31.66.6`.

## Étape 11 — Évaluer la détection

La détection tourne (étape 8). Rejouer plusieurs journées, puis comparer les alertes aux étiquettes :
```bash
python evaluation/run_campaign.py            # environ 2 h à 1 000 flux/s (8 rejeux)
python evaluation/evaluate.py --runs reports/runs.json
```
Pour un essai rapide : `python evaluation/run_campaign.py --only 2018-02-14` (14 min).
Résultats : `reports/evaluation.json` et `reports/evaluation_par_attaque.csv`
(taux de détection par attaque, fausses alertes, précision, latence des alertes).

## Étape 12 — Performance et tolérance aux pannes

```powershell
powershell -ExecutionPolicy Bypass -File scripts\perf_test.ps1     # 1 000 à 10 000 flux/s
python evaluation/fault_test.py                                     # panne de Spark en plein rejeu
```
Résultats : `reports/performance.json` (débit, latence, flux perdus) et
`reports/tolerance_pannes.json` (temps de reprise, flux perdus ou en double).

Charger aussi les statistiques du batch dans Cassandra (table `daily_stats`) :
`python scripts/load_daily_stats.py`

## Étape 13 — Modèle de Machine Learning (forêt aléatoire Spark MLlib)

Les règles à seuils ne voient que les attaques massives. Un modèle classe en plus **chaque flux**
(normal / attaque) d'après sa forme : durées, tailles de paquets, drapeaux TCP. Il vise les attaques
lentes (Slowloris, SlowHTTPTest) qui restent sous les seuils.

**1. Entraîner** (une seule fois ; arrêter Cassandra, Elasticsearch et Kibana pour libérer la mémoire) :
```bash
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 2500m spark/batch/train_model.py
```
- apprentissage sur 70 % des flux, test sur les 30 % restants (découpage par blocs d'une minute) ;
- le trafic normal est sous-échantillonné pour que les attaques rares comptent ;
- le port de destination et les adresses IP ne sont pas donnés au modèle ;
- résultats : `reports/ml_evaluation.json`, `ml_evaluation_par_attaque.csv`, `ml_importance_colonnes.png` ;
- modèle sauvegardé dans `models/rf_flows/`.

**2. Détecter** : rien à changer. `detect.py` charge le modèle au démarrage (`[ml] modèle chargé`).
La première fois après cette mise à jour, lancer avec `--reset` (l'état des fenêtres a une colonne de plus).
Une alerte `ML-Suspect` est émise quand, dans une fenêtre et vers un même port, au moins 30 flux
sont jugés suspects **et** qu'ils représentent au moins 20 % des flux vers ce port, **et** qu'aucune
règle n'a déjà donné l'alerte. Réglages dans `config/detection_rules.yaml` (`rules.ml_model`).
- `--no-ml` : règles seules (comme avant) ; sans dossier `models/rf_flows/`, c'est automatique.

Tester sur une attaque lente, invisible pour les règles :
```bash
python producer/producer.py --date 2018-02-15 --start-time 10:55 --limit 60000    # DoS Slowloris
python producer/producer.py --date 2018-02-16 --start-time 10:10 --limit 60000    # DoS SlowHTTPTest
```

**3. Comparer** : `python evaluation/evaluate.py` affiche un tableau « règles seules / règles + ML ».

**4. Voir le modèle travailler** : `python kibana/build_dashboard.py` crée aussi le tableau de bord
« IDS - Modèle de Machine Learning » : **http://localhost:5601/app/dashboards#/view/ids-ml-dashboard**
(flux jugés suspects comparés aux vraies attaques, ports visés, alertes `ML-Suspect`).
Exemple : `docs/captures/dashboard_ml.png`.

---

## Dépannage

| Problème | Solution |
|---|---|
| `port is already allocated` | Un autre programme utilise le port (8080, 9092…). Le fermer ou changer le port de gauche dans `docker-compose.yml`. |
| Port 9200 ou 5601 déjà pris (autre projet Elasticsearch/Kibana) | Arrêter l'autre projet, ou lancer avec d'autres ports : `$env:ES_PORT=9201; $env:KIBANA_PORT=5602; docker compose up -d` (PowerShell). |
| Le job Spark s'arrête avec `OutOfMemory` | Augmenter la RAM de Docker Desktop, ou réduire `--executor-memory`. |
| Aucun worker sur http://localhost:8080 | `docker compose logs spark-worker` puis `docker compose restart spark-worker`. |
| `Aucun fichier CSV trouvé` | Vérifier que le CSV est bien dans `data/raw/` à la racine du projet. |
| `NoBrokersAvailable` (producteur) | Kafka met ~20 s à démarrer : attendre puis relancer. Vérifier `docker compose logs kafka`. |
| Script `.sh` qui échoue sous Windows | Utiliser la commande PowerShell de l'étape 2. |
| `docker compose build` échoue avec `CERTIFICATE_VERIFY_FAILED` | Un antivirus ou un proxy inspecte le trafic HTTPS de Docker. Télécharger les bibliothèques sur le poste, puis reconstruire : `python -m pip download cassandra-driver==3.29.2 redis==5.2.1 async-timeout==5.0.1 -d spark/wheels --platform manylinux2014_x86_64 --python-version 3.10 --only-binary=:all:` |
| `[cassandra] indisponible` au démarrage de la détection | Cassandra n'est pas démarrée ou le schéma manque : `docker compose up -d cassandra`, attendre « healthy », puis `docker compose exec cassandra cqlsh -f /schema/schema.cql`. |

Arrêter tout : `docker compose down` (les données de `data/` sont conservées).

## Source des données

CSE-CIC-IDS2018 — Canadian Institute for Cybersecurity & CSE, bucket public `s3://cse-cic-ids2018` (région ca-central-1).
