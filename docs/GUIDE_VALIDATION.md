# Guide de validation — le projet de A à Z

*Préparé le 11/12/2026 pour la validation du 12/12/2026. Toutes les commandes de ce guide ont été
testées le 11/12 au soir sur ce poste.*

Ce guide tient en trois parties :
**A.** comprendre le projet (10 min de lecture) — **B.** quoi lancer et montrer demain, dans l'ordre —
**C.** les chiffres, les limites et les questions à préparer.

Pour aller plus loin sur un point : [GUIDE_PROJET.md](GUIDE_PROJET.md) (explications détaillées et dictionnaire).

---

# A. Comprendre le projet

## A.1 Le projet en une phrase

> Un système qui lit le trafic d'un réseau **en continu** et qui **sonne l'alarme en quelques secondes**
> quand il voit une cyberattaque (DDoS, force brute, scan de ports), sans perdre de données.

Titre officiel : *Analyse Big Data pour la détection en temps réel des cyberattaques dans les réseaux
informatiques.* On appelle ce genre de système un **IDS** (système de détection d'intrusions).

## A.2 Les données

Le jeu de données public **CSE-CIC-IDS2018** : du vrai trafic réseau enregistré pendant 10 jours, avec de
vraies attaques lancées pendant l'enregistrement.

- Une ligne = un **flux** = une connexion entre deux machines (durée, nombre de paquets, port visé…).
- Chaque flux a une **étiquette** : `Benign` (normal) ou le nom de l'attaque.
- **16,2 millions de lignes, 6,9 Go** : trop gros pour Excel, d'où le Big Data.

⚠️ À dire à l'enseignante : **les étiquettes ne servent jamais à détecter**. Elles servent seulement de
corrigé, pour vérifier après coup si l'alarme avait raison.

## A.3 La chaîne, étape par étape

Imagine une usine avec un tapis roulant :

```
 ARCHIVES          TAPIS ROULANT       INSPECTEUR             ARMOIRES               ÉCRAN
 Parquet      →       Kafka       →      Spark        →   Elasticsearch          →   Kibana
 (15,7 M flux)     (file d'attente)   (regarde chaque     Cassandra, Redis        (tableau de bord
                                       tranche de 10 s)   (gardent les résultats)  en direct)
```

| Étape | Ce qui se passe | Outil | Fichier du projet |
|---|---|---|---|
| 1. Nettoyer l'historique | Les 16,2 M lignes brutes sont nettoyées (doublons, cases vides, valeurs infinies) et converties en **Parquet** : 15,7 M flux, 2 Go au lieu de 6,9 Go | Spark (mode **batch**) | `spark/batch/clean_and_stats.py` |
| 2. Simuler le réseau | Un programme relit les flux dans l'ordre et les envoie à **1 000 flux par seconde**, comme s'ils arrivaient en direct | Python + **Kafka** | `producer/producer.py` |
| 3. Détecter | Spark lit Kafka en continu, découpe le temps en **fenêtres de 10 secondes**, compte, et compare à des **seuils** | Spark **Structured Streaming** | `spark/streaming/detect.py` |
| 4. Stocker | Les résultats et les alertes partent dans 3 bases NoSQL | Elasticsearch, **Cassandra**, **Redis** | `config/cassandra/schema.cql` |
| 5. Afficher | Un tableau de bord rafraîchi toutes les 5 secondes | **Kibana** | `kibana/build_dashboard.py` |
| 6. Évaluer | On compare les alertes aux étiquettes ; on mesure le débit, la latence, la reprise après panne | Scripts Python | `evaluation/`, résultats dans `reports/` |

Tout tourne dans **Docker** : un seul fichier (`docker-compose.yml`) lance les 8 services.

## A.4 Les 4 règles de détection (le cœur du projet)

Dans chaque fenêtre de 10 secondes, Spark compte et compare :

| Règle | Alerte si… | Seuil | Pourquoi ça marche |
|---|---|---|---|
| **Force brute** | trop de connexions très courtes (< 1 s) vers le port 21 (FTP) ou 22 (SSH) | ≥ 100 | trafic normal : 22 au maximum ; attaque : des milliers |
| **DDoS/DoS** (connexions) | trop de connexions vers un même port | ≥ 5 000 | trafic normal : 4 522 au maximum |
| **DDoS/DoS** (paquets) | trop de paquets par seconde vers un même port | ≥ 50 000 | trafic normal : 36 000 au maximum |
| **Scan de ports** | une même adresse vise trop de ports différents | ≥ 200 | trafic normal : 189 au maximum |

Les seuils sont dans `config/detection_rules.yaml` : on les change **sans toucher au code**.
Ils ont été choisis en mesurant le trafic normal de l'historique : le seuil est placé juste au-dessus.

## A.5 Les 5 idées à savoir expliquer

1. **Batch et streaming** — *batch* = traiter d'un coup des données déjà enregistrées (l'historique) ;
   *streaming* = traiter les données au fur et à mesure. Spark fait les deux (architecture **Lambda**).
2. **Pourquoi Kafka** — c'est une file d'attente qui **garde** les messages (6 h ici). Si Spark tombe en
   panne, les flux attendent dans Kafka : rien n'est perdu.
3. **Fenêtre glissante** — une fenêtre de 10 s qui avance de 5 s. Chaque flux est compté dans 2 fenêtres,
   donc une attaque à cheval sur deux fenêtres n'est pas ratée.
4. **Pourquoi 3 bases NoSQL** — chacune répond à une question différente :
   **Cassandra** (colonnes) « que s'est-il passé tel jour ? », **Redis** (clé-valeur, en mémoire)
   « que se passe-t-il maintenant ? », **Elasticsearch** (documents) « cherche-moi les alertes qui… ».
5. **Exactement une fois** — après une panne, Spark reprend où il s'était arrêté (*checkpoints*) et chaque
   alerte a un identifiant fixe, donc réécrire deux fois ne crée pas de doublon (écriture *idempotente*).

---

# B. Demain : quoi lancer et quoi montrer

Toutes les commandes se tapent dans **PowerShell**, dans le dossier du projet :
```powershell
cd C:\Users\Poste1-PC\projets\ids-bigdata\ids-bigdata
```

## B.1 Avant la séance (10 minutes, à faire en avance)

**1.** Démarrer **Docker Desktop** et attendre qu'il soit prêt (icône de la baleine fixe).

**2.** Lancer le script de préparation. Il arrête les autres projets Docker, démarre les 8 services,
attend qu'ils soient prêts et affiche les adresses :
```powershell
powershell -ExecutionPolicy Bypass -File scripts\demarrer_demo.ps1
```
Attendre la ligne verte **TOUT EST PRET** (2 à 3 minutes).

**3.** Faire une **répétition complète** de la démonstration (B.2) une fois avant la séance.

## B.2 La démonstration automatique (15 minutes) — le plus simple

Une seule commande. Le script fait tout à ta place, étape par étape :
```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1
```
À chaque étape, il affiche en **vert** ce qu'il faut **montrer** à l'enseignante, en **jaune** la
phrase à **dire**, puis il attend que tu appuies sur **Entrée** pour passer à la suite.
Tu n'as aucune commande à retenir.

| Étape | Ce que le script fait tout seul | Ce que tu montres à l'écran |
|---|---|---|
| 1. Présentation | Affiche les 8 services qui tournent | La liste des services ; tu présentes le projet |
| 2. Batch | Affiche les chiffres du nettoyage, ouvre 2 graphiques | Les chiffres (16,2 M → 15,7 M flux, 6,9 → 2 Go) et les graphiques |
| 3. Détection | Lance Spark Streaming, ouvre une fenêtre « SPARK » et 3 onglets (Spark, Kafka UI, Kibana) | La fenêtre SPARK (connexion Cassandra + Redis) ; l'onglet Spark : application *RUNNING* |
| 4. Attaque SSH | Rejoue 1 minute de trafic avec une attaque par force brute | **Kibana** : la courbe monte et les alertes *BruteForce port 22* apparaissent — c'est le moment fort |
| 5. NoSQL | Interroge Cassandra, Redis et Elasticsearch | Les mêmes alertes dans les 3 bases |
| 6. DDoS (facultatif) | Rejoue 1 minute d'attaque DDoS (Entrée = oui, N = non) | Kibana : alertes *DDoS/DoS port 80*, gravité *critical* |
| 7. Évaluation | Affiche les résultats mesurés | Le tableau de détection, les fausses alertes, le test de panne ; tu conclus |

**Conseils pour l'écran** : avant l'étape 4, mets la fenêtre PowerShell à gauche et l'onglet **Kibana** à
droite, pour que l'enseignante voie le rejeu et les alertes en même temps. Dans Kibana, le tableau de bord
se rafraîchit seul toutes les 5 secondes ; si rien ne s'affiche, choisis *Last 15 minutes* en haut à droite.

Si l'enseignante pose une question pendant la démo : réponds tranquillement, le script attend.

## B.3 Le détail de chaque étape (pour comprendre, ou pour tout faire à la main)

Le script `demo.ps1` lance exactement les commandes ci-dessous. Pour les lancer toi-même, ouvre
**3 fenêtres PowerShell** dans le dossier du projet, et ces onglets :

| Onglet | Adresse | Ce qu'on doit voir |
|---|---|---|
| Spark | http://localhost:8080 | 1 worker à l'état **ALIVE** |
| Kafka UI | http://localhost:8090 | les topics `network-flows` et `ids-alerts` |
| Kibana | http://localhost:5601 → menu ☰ → *Dashboards* → « IDS - Supervision en temps réel » | le tableau de bord |

Dans le terminal 1, lancer la détection (elle met environ 40 secondes à démarrer) :
```powershell
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --reset
```
Attendre ces 3 lignes, puis laisser tourner :
```
[cassandra] connecté au keyspace ids
[redis] connecté, seuils actifs publiés dans ids:thresholds
[detect] 3 requêtes démarrées, sortie = es, ...
```

### ① Présenter le projet (2 min) — rien à lancer
Dire :
> « Le problème : repérer une cyberattaque au milieu de millions de connexions, en quelques secondes.
> Ma chaîne : le jeu de données CSE-CIC-IDS2018 est rejoué dans Kafka, Spark Streaming l'analyse par
> fenêtres de 10 secondes, les résultats vont dans Elasticsearch, Cassandra et Redis, et Kibana les
> affiche. Un traitement batch Spark a d'abord nettoyé tout l'historique. »

Montrer `docker-compose.yml` (tout se lance en une commande) et, dans un terminal :
```powershell
docker compose ps
```
→ les 8 services sont « Up ».

### ② Le traitement batch (3 min) — on montre les résultats
**Ne pas relancer le batch** : il dure 16 minutes et les fichiers CSV bruts ont été supprimés pour gagner
de la place (ils restent téléchargeables). On montre ce qu'il a produit :
```powershell
Get-Content reports\rapport_nettoyage.json
```
Dire :
> « 16,2 millions de lignes brutes. Spark retire 59 en-têtes répétés, 95 760 lignes invalides,
> 409 295 doublons et 14 lignes datées de 1970 : il reste 15,7 millions de flux. Le CSV de 6,9 Go
> devient un Parquet de 2 Go, 3,4 fois plus petit, rangé par jour. Durée : 16 minutes. »

Montrer les 3 graphiques de `reports\` : `volume_par_jour.png`, `repartition_labels.png`
(85 % de trafic normal → données déséquilibrées), `top_ports.png`.
Montrer le dossier `data\processed\flows\` : un sous-dossier par jour (`date=2018-02-14`…) = le partitionnement.

### ③ La détection en temps réel (5 min) — le moment fort
Montrer le terminal 1 (la détection tourne) et http://localhost:8080 : l'application
**IDS-streaming-detect** est à l'état *RUNNING*.

Dans le **terminal 2**, rejouer l'attaque de force brute SSH du 14 février (dure 1 minute) :
```powershell
python producer/producer.py --date 2018-02-14 --start-time 02:00 --limit 60000
```
Pendant que ça tourne, montrer dans l'ordre :

1. **Terminal 2** : `débit réel 1,000 flux/s` → l'objectif du cahier des charges est tenu.
2. **Terminal 1** : des lignes `[ports] batch 12 : 60 lignes, 3 alerte(s)` → Spark détecte.
3. **Kafka UI** → *Topics* → `network-flows` → *Messages* : les flux arrivent en JSON.
4. **Kibana** : la courbe du trafic monte, le compteur d'alertes augmente, le tableau du bas montre les
   alertes **BruteForce, port 22**, avec la valeur mesurée, le seuil et la latence.

Dire :
> « Dans une fenêtre de 10 secondes, Spark a compté environ 5 000 connexions courtes vers le port 22.
> Le seuil est 100 : c'est une attaque par force brute. L'alerte arrive 2 à 5 secondes après les flux.
> La colonne `attack_labels` sert de corrigé : ce sont bien des flux étiquetés SSH-Bruteforce. »

### ④ Les bases NoSQL (2 min)
Dans le **terminal 3** :
```powershell
docker compose exec cassandra cqlsh -e "SELECT alert_time, dst_port, severity, metric_value, threshold FROM ids.alerts_by_type WHERE alert_type='BruteForce' AND day=toDate(now()) LIMIT 5"
docker compose exec redis redis-cli HGETALL ids:counters:alerts
docker compose exec redis redis-cli HGETALL ids:thresholds
curl.exe "localhost:9200/_cat/indices/ids-*?v"
```
Dire :
> « Les mêmes alertes sont dans les trois bases. Cassandra garde l'historique, avec une table par
> question. Redis garde l'état du moment en mémoire : compteurs d'alertes et seuils actifs.
> Elasticsearch sert à la recherche et alimente Kibana. »

### ⑤ Une deuxième attaque (2 min) — si le temps le permet
Un DDoS (alerte **DDoS/DoS, port 80**, gravité *critical*) :
```powershell
python producer/producer.py --date 2018-02-21 --start-time 02:10 --limit 60000
```
Ou du trafic normal, pour montrer qu'il n'y a **aucune alerte** sur cet extrait :
```powershell
python producer/producer.py --date 2018-02-14 --start-time 05:00 --limit 60000
```

### ⑥ L'évaluation (2 min) — on montre les résultats
```powershell
Get-Content reports\evaluation_par_attaque.csv
Get-Content reports\tolerance_pannes.json
```
Donner les chiffres de la partie C ci-dessous, **limites comprises**.

### ⑦ Conclure (1 min)
> « Les 5 objectifs du cahier des charges sont atteints : batch sur tout l'historique, ingestion à plus
> de 1 000 flux par seconde, détection en temps réel, tableau de bord, évaluation chiffrée, avec
> trois bases NoSQL. La limite principale : des règles à seuils ne voient que les attaques massives.
> La suite logique est d'ajouter un modèle de machine learning dans le même flux. »

## B.4 Si quelque chose ne marche pas

| Problème | Quoi faire |
|---|---|
| `NoBrokersAvailable` au lancement du producteur | Kafka démarre encore : attendre 20 secondes et relancer. |
| Le script `demo.ps1` s'arrête à l'étape 3 (« La détection n'a pas démarré ») | Relancer `scripts\demarrer_demo.ps1`, attendre **TOUT EST PRET**, puis relancer `scripts\demo.ps1`. |
| Rien ne s'affiche dans Kibana | En haut à droite, choisir *Last 15 minutes*. Vérifier que la détection tourne (fenêtre SPARK). |
| Le terminal 1 affiche `[cassandra] indisponible` | Ce n'est pas bloquant : la détection continue. Relancer `scripts\demarrer_demo.ps1` puis la détection. |
| `port is already allocated` | Un autre projet Docker utilise le port : relancer `scripts\demarrer_demo.ps1` (il les arrête). |
| Spark plante avec `OutOfMemory` | `docker compose stop cassandra redis`, puis relancer la détection (elle marche sans eux). |
| Le tableau de bord a disparu de Kibana | `python kibana/build_dashboard.py` |
| Tout est bloqué | `docker compose down`, puis relancer `scripts\demarrer_demo.ps1`. En dernier recours, montrer les captures du rapport (`rapport\figures\kibana_dashboard.png`, `spark_ui.png`) et les fichiers de `reports\`. |

## B.5 Après la séance

```powershell
docker compose down
```
Les données et le contenu des bases sont conservés. Pour retrouver l'autre projet (Odoo) :
`docker start repair_db repair_odoo`.

---

# C. Les chiffres, les limites, les questions

## C.1 Les chiffres à connaître

Tous ces chiffres sont **mesurés** et se retrouvent dans le dossier `reports\`.

**Batch** (`rapport_nettoyage.json`)

| Mesure | Valeur |
|---|---|
| Lignes brutes → flux propres | 16 233 002 → **15 727 874** |
| Taille CSV → Parquet | 6,9 Go → **2,0 Go** (3,4 fois plus petit) |
| Durée | 16 min 27 s |
| Trafic normal / attaques | 85 % / 15 % (14 types d'attaques) |

**Détection** (`evaluation.json`) — rejeux à 1 000 flux/s, alertes comparées aux étiquettes

<!-- DETECTION:DEBUT -->
*Mesuré sur 8 rejeux (7 journées entières + un extrait du 20 février) : 7,47 millions de flux.
Campagne terminée le 11/12/2026.*

| Attaque | Part des flux d'attaque détectés | Règle déclenchée |
|---|---|---|
| Force brute FTP | **100 %** | BruteForce |
| Force brute SSH | **100 %** | BruteForce |
| DoS SlowHTTPTest | **100 %** | BruteForce (l'attaque vise le port 21) |
| DDoS LOIC-UDP | **100 %** | DDoS/DoS |
| DoS GoldenEye | 83 % | DDoS/DoS |
| DDoS HOIC | 49 % | DDoS/DoS |
| Botnet | 35 % | DDoS/DoS |
| DDoS LOIC-HTTP | 16 % (seulement pendant les pics) | DDoS/DoS |
| DoS Hulk | 13 % (seulement pendant les pics) | DDoS/DoS |
| DoS Slowloris | 0 % (attaque lente) | aucune |
| Attaques web (force brute, XSS, injection SQL) | 0 % (très peu de flux) | aucune |
| Infiltration | 0 % (attaque discrète) | aucune |

- **Alertes : 262 émises, 253 justes, 9 fausses** (précision 96,6 %). Les 9 fausses alertes viennent de
  pics de trafic normal, les 22 et 28 février.
- **Latence des alertes** : médiane 3,0 s ; 95 % des alertes en moins de 5,6 s.
<!-- DETECTION:FIN -->

**Comment lire ce tableau** : quand le système sonne, il a presque toujours raison (253 fois sur 262).
Mais il ne voit pas tout : il détecte très bien ce qui est massif et rapide, mal ce qui est lent ou discret.

**Scan de ports** (trafic fabriqué, car absent du jeu de données) : 1 000 ports balayés en 10 s →
3 alertes PortScan, 0 fausse alerte.

**Performance** (`performance.json`) — 90 secondes de trafic à chaque débit

| Débit envoyé | Flux perdus | Latence médiane |
|---|---|---|
| 1 000 flux/s (objectif du cahier des charges) | **0** | 3,0 s |
| 2 000 flux/s | **0** | 3,0 s |
| 5 000 flux/s | **0** | 4,1 s |
| ~10 000 flux/s | **0** (Spark traite ~7 000 flux/s, le reste attend dans Kafka puis est traité) | 3,4 s |

**Tolérance aux pannes** (`tolerance_pannes.json`) — Spark tué brutalement en plein rejeu, puis relancé

| Mesure | Valeur |
|---|---|
| Flux envoyés / flux comptés à la fin | 120 000 / **120 000** |
| Flux perdus / comptés deux fois | **0 / 0** |
| Temps de reprise | 23,5 s |

## C.2 Les limites — à dire soi-même, avant qu'on le demande

- Des règles à seuils détectent bien les attaques **massives** (force brute, pics de DoS), mais **pas** les
  attaques **lentes ou discrètes** : elles ressemblent à du trafic normal et ne dépassent aucun seuil.
- Le trafic est **rejoué** à partir d'un enregistrement (pas capturé en direct), et accéléré à 1 000 flux/s.
- Les étiquettes du jeu de données contiennent des **erreurs connues** : le corrigé est imparfait.
- Les seuils sont calibrés et testés sur le **même** jeu de données.
- Le jeu de données n'a **pas de scan de ports** étiqueté : cette règle est testée sur du trafic fabriqué
  (`producer/synthetic_scan.py`).
- Tout tourne sur **un seul PC** (1 worker Spark, 1 broker Kafka) : on prouve que l'architecture
  fonctionne, pas sa capacité maximale.

## C.3 Questions probables

| Question | Réponse courte |
|---|---|
| Pourquoi c'est du Big Data ? | Volume (16 M lignes, 6,9 Go), vélocité (1 000 flux/s et plus, en continu), variété (80 colonnes), véracité (doublons, valeurs invalides à nettoyer). |
| Pourquoi Kafka ? | Il garde les messages : si Spark tombe, rien n'est perdu. Il sépare la source du traitement. |
| Pourquoi Spark ? | Un seul moteur pour le batch et le streaming, et on peut ajouter des machines sans changer le code. |
| Pourquoi Parquet ? | Format en colonnes compressé : 3,4 fois plus petit, et on ne lit que les colonnes utiles. |
| Pourquoi Cassandra **et** Redis ? | Deux familles NoSQL, deux usages : Cassandra = historique (beaucoup d'écritures) ; Redis = état du moment (en mémoire). |
| Comment est modélisée Cassandra ? | Une table par question (`alerts_by_type`, `alerts_by_port`…). Les alertes sont écrites dans deux tables : c'est la **dénormalisation**, car Cassandra n'a pas de jointures. |
| Comment les seuils ont-ils été fixés ? | En mesurant le maximum du trafic normal dans l'historique, par fenêtre de 10 s ; le seuil est placé juste au-dessus. |
| C'est quoi une fenêtre glissante ? | 10 s de large, avance de 5 s : chaque flux est dans 2 fenêtres. |
| C'est quoi le watermark ? | Le temps pendant lequel Spark attend les flux en retard (10 s) avant de fermer une fenêtre. |
| Utilisez-vous le machine learning ? | Non : des règles à seuils, simples à expliquer et rapides. Le ML est la perspective principale. |
| Les étiquettes servent-elles à détecter ? | Jamais. Seulement à vérifier après coup. |
| Est-ce du vrai temps réel ? | Du *quasi* temps réel : Spark traite par micro-lots de 2 secondes, l'alerte arrive en quelques secondes. |
| Pourquoi certaines attaques sont manquées ? | Elles font peu de flux ou ressemblent au trafic normal : aucun seuil de volume n'est dépassé. Baisser le seuil créerait de fausses alertes. |
| Que se passe-t-il si Spark tombe ? | Kafka garde les flux, Spark reprend à son checkpoint. Test : 120 000 flux comptés sur 120 000, reprise en 23,5 s. |
| Comment passer à l'échelle ? | Ajouter des workers Spark, des brokers Kafka, des nœuds Cassandra. Le topic a déjà 3 partitions lues en parallèle. |

Plus de questions et un dictionnaire des termes : [GUIDE_PROJET.md](GUIDE_PROJET.md), parties 8 et 10.
