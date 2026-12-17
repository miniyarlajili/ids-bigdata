# Démonstration devant l'enseignante (15 à 20 min)

## Avant la séance (la veille ou 30 min avant)

1. Docker Desktop lancé, **au moins 6 Go de RAM**. Arrêter les autres projets Elasticsearch/Kibana.
2. Tout démarrer **à l'avance** (Kafka et Elasticsearch mettent 1 à 2 min) :
   ```powershell
   docker compose up -d
   docker compose ps
   ```
   Attendre que `cassandra` soit « healthy » ; la première fois, créer son schéma :
   `docker compose exec cassandra cqlsh -f /schema/schema.cql`
3. Importer le tableau de bord (une seule fois) : `python kibana/build_dashboard.py`
4. Ouvrir à l'avance ces onglets :
   - Spark : http://localhost:8080
   - Kafka UI : http://localhost:8090
   - Kibana → tableau de bord « IDS - Supervision en temps réel » : http://localhost:5601
5. Ouvrir `reports/` (graphiques PNG, `rapport_nettoyage.json`, `evaluation.json`, `performance.json`, `tolerance_pannes.json`).
6. Faire une répétition complète une fois. **Prévoir des captures d'écran** au cas où Docker plante.

Ne pas relancer le batch pendant la séance (16 min) : montrer ses résultats.

---

## Déroulé

### 1. Présentation (2 min) — pas de commande
Dire :
> « Le problème : détecter une cyberattaque au milieu de millions de flux réseau, en quelques
> secondes. Notre chaîne : CSE-CIC-IDS2018 → Kafka → Spark Streaming → Elasticsearch → Kibana,
> plus un traitement batch Spark de l'historique. »

Montrer le schéma de l'architecture (rapport) et `docker-compose.yml` : tout se lance en une commande.

### 2. Traitement batch (3 min) — montrer les résultats
Montrer `reports/rapport_nettoyage.json` et les graphiques.
> « 16,2 millions de flux bruts. Spark supprime les en-têtes répétés, les valeurs vides ou
> infinies, les doublons et 14 dates de 1970 : il reste 15,7 millions de flux. Le CSV de 6,9 Go
> devient un Parquet de 2 Go, 3,4 fois plus petit, partitionné par jour. Durée : 16 minutes. »

Montrer la répartition des attaques : 85 % de trafic normal → données déséquilibrées.

### 3. Lancer la détection temps réel (terminal 1)
```powershell
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --reset
```
Montrer http://localhost:8080 : l'application tourne sur le worker.
> « Spark lit Kafka en continu. Toutes les 5 secondes il calcule, sur les 10 dernières
> secondes, des indicateurs par port et par adresse source, et les compare aux seuils du
> fichier `detection_rules.yaml`. Les résultats partent vers Elasticsearch, Cassandra, Redis et Kafka. »

Le terminal affiche `[cassandra] connecté` et `[redis] connecté` : montrer ces lignes.

### 4. Rejouer une attaque (terminal 2)
SSH-Bruteforce (le plus parlant) :
```powershell
python producer/producer.py --date 2018-02-14 --start-time 02:00 --limit 60000
```
- Le débit affiché : **~1 000 flux/s** (objectif du cahier des charges).
- Kafka UI → Topics → `network-flows` → Messages : les flux arrivent.
> « Le producteur rejoue le vrai trafic du 14 février dans l'ordre chronologique. »

### 5. Tableau de bord Kibana (3 min) — le moment fort
Dans Kibana (rafraîchi toutes les 5 s), montrer :
- la courbe du trafic par seconde ;
- l'alerte **force brute sur le port 22** qui apparaît ;
- le tableau des dernières alertes : type, gravité, valeur mesurée, seuil, **latence**.
> « L'alerte arrive 1 à 3 secondes après le début de l'attaque. Les étiquettes du jeu de données
> ne servent jamais à détecter : elles servent seulement à vérifier qu'on a raison. »

Montrer ensuite les **bases NoSQL** (terminal 3) :
```powershell
docker compose exec cassandra cqlsh -e "SELECT alert_time, dst_port, severity, metric_value, threshold FROM ids.alerts_by_type WHERE alert_type='BruteForce' AND day=toDate(now()) LIMIT 5"
docker compose exec redis redis-cli HGETALL ids:counters:alerts
docker compose exec redis redis-cli LRANGE ids:alerts:latest 0 0
```
> « Cassandra garde l'historique, une table par question ; Redis garde l'état du moment, en mémoire. »

Si le temps le permet, une 2e attaque (DDoS) :
```powershell
python producer/producer.py --date 2018-02-21 --start-time 02:10 --limit 60000
```

### 6. Tolérance aux pannes (2 min) — optionnel mais impressionnant
1. Pendant que le producteur envoie, **Ctrl+C** dans le terminal 1 (Spark s'arrête).
2. Le producteur continue d'envoyer quelques secondes.
3. Relancer Spark **sans `--reset`**.
> « Kafka a gardé les messages, et Spark reprend à partir de ses checkpoints. Nos tests :
> 120 000 flux comptés sur 120 000 envoyés, sans perte ni doublon. »

### 7. Conclusion (1 min)
> « Batch sur l'historique complet ; ingestion jusqu'à 5 000 flux/s sans perte ; alertes en
> 3 secondes ; reprise exacte après une panne ; trois bases NoSQL alimentées en temps réel.
> Sur la campagne de 8 rejeux : force brute détectée à 100 %, 9 fausses alertes sur 262 ; mais les
> attaques lentes ou discrètes échappent aux seuils — c'est la limite des règles, et la
> perspective principale est d'ajouter un modèle de machine learning dans le même flux. »

---

## Questions probables et réponses

| Question | Réponse |
|---|---|
| Pourquoi Kafka et pas directement Spark ? | Kafka garde les messages (6 h ici) : si Spark tombe, rien n'est perdu. Il découple la source du traitement. |
| Pourquoi Spark et pas Flink ? | Le même moteur et le même code pour le batch et le streaming. Une latence de quelques secondes suffit à un IDS. |
| Pourquoi Parquet ? | Format colonne compressé : 3,4 fois plus petit, et Spark ne lit que les colonnes utiles. |
| Comment avez-vous fixé les seuils ? | À partir du trafic normal de l'historique, puis mis à l'échelle selon le débit de rejeu. Ils sont dans un fichier YAML, modifiables sans toucher au code. |
| Qu'est-ce qu'une fenêtre glissante ? | Une fenêtre de 10 s qui avance de 5 s : chaque flux est compté dans 2 fenêtres, on ne rate pas une attaque à cheval sur deux fenêtres. |
| Et le watermark ? | Le temps d'attente des flux en retard ; au-delà, la fenêtre est fermée et la mémoire libérée. |
| Utilisez-vous le machine learning ? | Non, des règles à seuils : explicables et rapides. Le ML est une suite possible. |
| Pourquoi Cassandra et Redis ? | Deux familles NoSQL : Cassandra (colonnes) pour l'historique, beaucoup d'écritures ; Redis (clé-valeur, en mémoire) pour l'état temps réel. |
| Limites ? | Les seuils ne voient que les attaques massives ; étiquettes du jeu de données imparfaites (Liu et al. 2022) ; rejeu accéléré ; pas de scan de ports étiqueté (testé en synthétique) ; un seul nœud Spark (sur un PC). |
| Comment avez-vous évalué ? | 8 rejeux (7 journées entières + extrait du 20/02) à 1 000 flux/s, alertes comparées aux étiquettes par fenêtre : taux de détection, précision, fausses alertes ; tests de débit (1 000 à 10 000 flux/s) et de panne (`kill -9`). |

## Si quelque chose plante

| Problème | Solution rapide |
|---|---|
| `NoBrokersAvailable` | Kafka démarre encore : attendre 20 s et relancer. |
| Rien dans Kibana | Vérifier `curl "localhost:9200/_cat/indices/ids-*?v"` ; élargir la période en haut à droite (Last 15 minutes). |
| Spark `OutOfMemory` | Arrêter Cassandra et Redis : `docker compose stop cassandra redis` (la détection continue sans eux). |
| `[cassandra] indisponible` | Cassandra pas prête ou schéma absent : la détection continue ; créer le schéma puis relancer. |
| Port déjà utilisé | Arrêter l'autre projet Elasticsearch/Kibana. |
| Tout plante | Montrer les captures d'écran préparées. |
