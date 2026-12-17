# Guide du projet : détection d'intrusions réseau en temps réel

*Version du 01/12/2026 — projet terminé. Ce guide explique simplement, étape par étape : l'objectif du
projet, ce qui a été réalisé et pourquoi, les résultats obtenus, comment tout tester soi-même, et les
questions à préparer pour la soutenance.*

---

## Sommaire

1. [L'objectif du projet en une page](#1-lobjectif-du-projet-en-une-page)
2. [Les données utilisées](#2-les-données-utilisées)
3. [L'architecture : qui fait quoi ?](#3-larchitecture--qui-fait-quoi-)
4. [Les étapes réalisées, une par une](#4-les-étapes-réalisées-une-par-une)
5. [Les résultats à connaître par cœur](#5-les-résultats-à-connaître-par-cœur)
6. [Comment tester le projet, pas à pas](#6-comment-tester-le-projet-pas-à-pas)
7. [Limites et perspectives](#7-limites-et-perspectives)
8. [Préparer la soutenance](#8-préparer-la-soutenance)
9. [Le rapport LaTeX](#9-le-rapport-latex)
10. [Petit dictionnaire des mots techniques](#10-petit-dictionnaire-des-mots-techniques)

---

## 1. L'objectif du projet en une page

### Le problème
Dans une entreprise, des **millions de connexions** passent chaque jour sur le réseau. Parmi elles se cachent
des **cyberattaques** :

| Attaque | En termes simples |
|---|---|
| **DDoS / DoS** | Inonder un serveur de demandes pour le faire tomber, comme 10 000 personnes qui appellent un standard en même temps. |
| **Force brute** | Essayer des milliers de mots de passe, très vite, sur un service de connexion (SSH, FTP). |
| **Scan de ports** | Tester toutes les « portes » d'une machine pour trouver celles qui sont ouvertes. |
| **Botnet, infiltration** | Machines piratées contrôlées à distance, intrus discret déjà dans le réseau. |

Un humain ne peut pas surveiller autant de connexions. Les outils classiques analysent souvent les journaux
**après coup**, des heures plus tard, quand le mal est fait.

### La question à laquelle le projet répond
> Comment analyser **en temps réel** un très grand volume de trafic réseau pour **détecter automatiquement**
> les cyberattaques, **sans perdre de données** et en **limitant les fausses alertes** ?

### La solution, avec une image
Le projet construit une **chaîne de surveillance automatique**, comme dans une usine :

```
 Archives       Tapis roulant      Inspecteur           Armoires             Écran de contrôle
 (données)  →     (Kafka)      →    (Spark)      →   (3 bases NoSQL)    →       (Kibana)
 16 millions     les connexions     il regarde        Elasticsearch,          on voit le trafic
 de connexions   arrivent une à     chaque tranche    Cassandra, Redis        et les alertes
 enregistrées    une, en continu    de 10 secondes    gardent les résultats   en direct
                                    et sonne l'alarme
```

### Les 5 objectifs du cahier des charges — tous atteints

| N° | Objectif | Outil | État |
|---|---|---|---|
| 1 | Nettoyer et analyser tout l'historique (~16 millions de connexions) | Spark (mode batch) | ✅ |
| 2 | Simuler un trafic réseau continu, au moins 1 000 connexions par seconde | Python + Kafka | ✅ |
| 3 | Détecter les attaques en temps réel avec des règles sur des fenêtres de temps | Spark Structured Streaming | ✅ |
| 4 | Afficher le trafic et les alertes sur un tableau de bord | Elasticsearch + Kibana | ✅ |
| 5 | Évaluer le système : attaques trouvées, fausses alertes, débit, latence | Scripts d'évaluation | ✅ |
| + | Utiliser au moins 2 bases NoSQL de familles différentes | Cassandra + Redis (+ Elasticsearch) | ✅ |

---

## 2. Les données utilisées

Le projet utilise le jeu de données public **CSE-CIC-IDS2018**. C'est du **vrai trafic réseau**, enregistré
pendant 10 jours par le Canadian Institute for Cybersecurity. Des attaques réelles ont été lancées pendant
l'enregistrement.

Chaque ligne est un **flux**, c'est-à-dire une connexion entre deux machines, décrite par environ 80 mesures :
durée, nombre de paquets, nombre d'octets, port de destination, drapeaux TCP…
Chaque flux porte aussi une **étiquette** : `Benign` (normal) ou le nom de l'attaque.

> ⚠️ **Règle importante** : les étiquettes ne servent **jamais** à détecter. Le système doit trouver les attaques
> seul. Les étiquettes servent uniquement à **vérifier** s'il a eu raison (comme le corrigé d'un examen).

### Les chiffres
| | Valeur |
|---|---|
| Lignes brutes | 16 233 002 |
| Flux après nettoyage | **15 727 874** |
| Taille en CSV | 6,9 Go |
| Taille en Parquet (après conversion) | **2,0 Go** (3,4 fois plus petit) |
| Part de trafic normal | 85 % |
| Part d'attaques | 15 % (14 types d'attaques) |

**Pourquoi c'est du « Big Data » ?** 16 millions de lignes, c'est trop pour Excel ou pour un simple script
Python en mémoire. En plus, le trafic arrive en continu, à plus de 1 000 lignes par seconde. Il faut donc un
traitement **distribué**, d'où Spark et Kafka. On retrouve les « V » du Big Data : **V**olume (6,9 Go),
**V**élocité (1 000 flux/s et plus), **V**ariété (80 attributs), **V**éracité (valeurs manquantes, doublons),
**V**aleur (les alertes).

**À savoir (limite connue)** : des chercheurs ont montré que ce jeu de données contient des **erreurs
d'étiquetage** (certaines attaques visaient un port fermé, l'étiquette « Infiltration » est en grande partie
fausse). C'est expliqué dans l'état de l'art du rapport. Les étiquettes sont donc un corrigé *imparfait*.

---

## 3. L'architecture : qui fait quoi ?

```
  CSV bruts ──► SPARK BATCH ──► PARQUET (15,7 M flux, 1 dossier par jour) ──► statistiques, seuils
                                   │
                                   ▼
                         producer/producer.py          rejoue les flux, dans l'ordre, à 1 000 flux/s
                                   │ messages JSON
                                   ▼
                         KAFKA  topic network-flows    file d'attente : rien ne se perd
                                   │
                                   ▼
                         SPARK STRUCTURED STREAMING    fenêtres de 10 s → indicateurs → règles → alertes
                         spark/streaming/detect.py
                                   │
        ┌──────────────────┬───────┴──────────┬─────────────────────┐
        ▼                  ▼                  ▼                     ▼
  ELASTICSEARCH        CASSANDRA            REDIS              KAFKA ids-alerts
  recherche            historique           état temps réel    diffusion des alertes
        │              (par jour)           (dernières alertes, vers d'autres systèmes
        ▼                                    compteurs, seuils)
     KIBANA  tableau de bord  http://localhost:5601
```

C'est une **architecture Lambda** : une partie *batch* (l'historique, en haut), une partie *vitesse*
(le temps réel, au milieu) et une partie *service* (stockage et affichage, en bas).

| Outil | Rôle dans le projet | Pourquoi lui ? |
|---|---|---|
| **Docker / docker-compose** | Lance tous les outils d'une seule commande | Même environnement sur toutes les machines |
| **Apache Spark** | Calcule sur des millions de lignes, en batch et en temps réel | Un seul moteur pour les deux, ajout de machines possible |
| **Parquet** | Format de stockage des données propres | Compact (3,4× plus petit), on ne lit que les colonnes utiles |
| **Apache Kafka** | File d'attente des connexions | Garde les messages : si Spark tombe, rien n'est perdu |
| **Python** (producteur) | Rejoue le jeu de données dans Kafka | Simple, débit réglable |
| **Elasticsearch** (NoSQL documents) | Indexe les résultats et les alertes | Recherche et agrégations rapides pour Kibana |
| **Cassandra** (NoSQL colonnes) | Historique : trafic par seconde, alertes par type et par port | Faite pour beaucoup d'écritures, séries temporelles |
| **Redis** (NoSQL clé-valeur) | État du moment : dernières alertes, compteurs, seuils | En mémoire, réponse immédiate |
| **Kibana** | Tableau de bord en direct | Graphiques sans programmation |

**Pourquoi trois bases ?** Parce qu'aucune ne répond bien à toutes les questions. C'est la *persistance
polyglotte* : Cassandra répond à « que s'est-il passé tel jour ? », Redis à « que se passe-t-il maintenant ? »,
Elasticsearch à « cherche-moi toutes les alertes qui… ».

### Les fichiers du projet

```
ids-bigdata/
├── docker-compose.yml             ← lance tous les services
├── config/
│   ├── detection_rules.yaml       ← les SEUILS des règles (modifiables sans toucher au code)
│   └── cassandra/schema.cql       ← les tables Cassandra
├── spark/
│   ├── Dockerfile                 ← image Spark + connecteur Kafka + clients des 3 bases
│   ├── batch/clean_and_stats.py   ← ÉTAPE 1 : nettoyage + Parquet + statistiques
│   └── streaming/detect.py        ← ÉTAPES 3 et 4 : détection en temps réel + écriture dans les bases
├── producer/
│   ├── producer.py                ← ÉTAPE 2 : rejeu du trafic dans Kafka
│   └── synthetic_scan.py          ← fabrique un scan de ports (absent du jeu de données)
├── kibana/build_dashboard.py      ← ÉTAPE 5 : génère et importe le tableau de bord
├── evaluation/                    ← ÉTAPE 6 : campagne, évaluation, performance, test de panne
├── scripts/                       ← téléchargement, test de performance, statistiques vers Cassandra
├── reports/                       ← tous les résultats chiffrés (JSON, CSV, graphiques)
├── rapport/                       ← le rapport LaTeX
├── README.md                      ← guide technique (toutes les commandes)
└── docs/GUIDE_PROJET.md, DEMO.md  ← ce guide, et le déroulé de la soutenance
```

---

## 4. Les étapes réalisées, une par une

### Étape 0 : mise en place de l'environnement
- **But** : avoir tous les outils prêts sur un seul poste.
- **Réalisé** : `docker-compose.yml` déclare Kafka, Spark (1 maître + 1 travailleur), Elasticsearch, Kibana,
  Cassandra et Redis. Un service `kafka-init` crée automatiquement les files Kafka. Le code est sur GitHub.

### Étape 1 : traitement batch de l'historique (objectif 1)
- **But** : transformer 16 millions de lignes brutes en données propres, et produire des statistiques.
- **Fichier** : `spark/batch/clean_and_stats.py`
- **Méthode, en 4 phases** (pour ne jamais trier 16 millions de lignes d'un coup, car le disque est petit) :

| Phase | Ce qu'elle fait | Image | Durée |
|---|---|---|---|
| A. Conversion | Lit chaque CSV, donne le bon type à chaque colonne, l'écrit en Parquet | Ranger les dossiers dans des classeurs | 171 s |
| B. Bilan | Compte les lignes invalides et les colonnes inutiles | Faire l'inventaire | 314 s |
| C. Doublons | Supprime les lignes en double, jour par jour | Jeter les photocopies | 478 s |
| D. Statistiques | Volume par jour, répartition des attaques, ports les plus visés + graphiques | Faire le bilan chiffré | 22 s |

- **Nettoyage effectué** : 59 en-têtes répétés, 95 760 lignes invalides (cases vides, valeurs infinies),
  409 295 doublons, 8 colonnes constantes (toujours la même valeur, donc inutiles), 14 lignes datées de 1970.
- **Résultat** : 15 727 874 flux propres en Parquet, rangés par jour, en **16 min 27 s**.

### Étape 2 : simulation du trafic avec Kafka (objectif 2)
- **But** : faire comme si les connexions arrivaient en direct sur un vrai réseau.
- **Fichier** : `producer/producer.py`
- **Méthode** : il lit le Parquet jour par jour, trie les flux par heure, et les envoie dans Kafka en JSON à un
  **débit réglable** (`--rate 1000`). Il ajoute à chaque flux l'heure d'envoi (`event_time`), que Spark utilise
  pour ses fenêtres de temps.
- **Options utiles** : `--date`, `--start-time` (démarrer juste avant une attaque), `--limit`, `--dry-run`.
- **Résultat** : débit tenu exactement, de 1 000 jusqu'à près de 10 000 flux/s.

### Étape 3 : détection en temps réel (objectif 3) — le cœur du projet
- **Fichier** : `spark/streaming/detect.py`

**① Lire en continu.** Spark se branche sur Kafka et reçoit les flux au fil de l'eau, par petits paquets
toutes les 2 secondes (*micro-lots*).

**② Découper le temps en fenêtres de 10 secondes.** On ne juge pas une connexion seule : on regarde ce qui se
passe pendant 10 secondes. Les fenêtres **glissent de 5 secondes** :
```
fenêtre 1 : |00s ─────────── 10s|
fenêtre 2 :        |05s ─────────── 15s|
fenêtre 3 :               |10s ─────────── 20s|
```
Chaque flux est donc compté dans 2 fenêtres : une attaque à cheval sur deux fenêtres n'est pas ratée.

**③ Calculer des indicateurs**, trois calculs en parallèle :

| Calcul | Groupé par | Indicateurs | Sert à |
|---|---|---|---|
| Par port | fenêtre + port de destination | nb de connexions, paquets/s, connexions courtes | DDoS/DoS, force brute |
| Par source | fenêtre + adresse IP source | nb de ports différents visés | scan de ports |
| Trafic global | chaque seconde | nb de flux, paquets, latence | tableau de bord, mesures |

**④ Appliquer les règles.** Si un indicateur dépasse son seuil, une alerte est créée :

| Règle | Se déclenche si… (dans une fenêtre de 10 s) | Seuil | Gravité |
|---|---|---|---|
| **Force brute** | connexions courtes (< 1 s) vers le port 21 (FTP) ou 22 (SSH) | ≥ 100 | élevée |
| **DDoS/DoS** (connexions) | connexions vers un même port | ≥ 5 000 | critique |
| **DDoS/DoS** (paquets) | paquets par seconde vers un même port | ≥ 50 000 | critique |
| **Scan de ports** | ports différents visés par une même adresse source | ≥ 200 | élevée |

**Comment les seuils ont été choisis.** En mesurant le trafic réel de l'historique, découpé en fenêtres de 10 s :

| Indicateur | Trafic normal (maximum observé) | Pendant une attaque | Seuil choisi |
|---|---|---|---|
| Connexions courtes vers 21/22 | 22 | 1 700 à 6 300 | 100 |
| Connexions vers un même port | 4 522 | 6 900 à 10 000 | 5 000 |
| Paquets/s vers un même port | 36 000 | jusqu'à 14 millions | 50 000 |
| Ports différents par source | 189 | (pas d'attaque de ce type dans les données) | 200 |

Le seuil est placé **entre** le normal et l'attaque. Tous les seuils sont dans `config/detection_rules.yaml`.

**Fiabilité (à bien comprendre, question fréquente).** Trois mécanismes :
1. **Kafka garde les messages** 6 h : si Spark est arrêté, les flux attendent.
2. **Les checkpoints** : Spark note régulièrement où il en est. S'il plante, il reprend au même endroit.
3. **Les écritures idempotentes** : chaque résultat a un identifiant fixe (par exemple
   `brute_force|22|2026-12-01T20:38:45Z`). Si un calcul est refait après une panne, le résultat **remplace**
   l'ancien au lieu de créer un doublon.

Résultat : chaque flux est compté **exactement une fois**, même après une panne.

### Étape 4 : écriture dans les bases NoSQL
Dans le même programme, à chaque micro-lot, les résultats partent vers 4 destinations :

| Destination | Ce qu'on y écrit | Comment le voir |
|---|---|---|
| **Elasticsearch** | 3 index : `ids-traffic` (trafic par seconde), `ids-ports` (indicateurs par fenêtre et port), `ids-alerts` (alertes) | Kibana, ou `curl.exe "localhost:9200/_cat/indices/ids-*?v"` |
| **Cassandra** | 4 tables : `traffic_by_window`, `alerts_by_type`, `alerts_by_port`, `daily_stats` | `docker compose exec cassandra cqlsh` |
| **Redis** | `ids:alerts:latest` (100 dernières alertes), `ids:counters:alerts`, `ids:traffic:current`, `ids:thresholds` | `docker compose exec redis redis-cli` |
| **Kafka** `ids-alerts` | chaque nouvelle alerte | Kafka UI (http://localhost:8090) |

**Point de conception Cassandra à savoir expliquer** : on crée **une table par question**. Les mêmes alertes
sont écrites dans deux tables (`alerts_by_type` et `alerts_by_port`) avec des clés différentes. Cette
duplication volontaire s'appelle la **dénormalisation** : Cassandra n'a pas de jointures, donc on prépare la
réponse à l'avance.

**Point de conception Redis** : pour ne pas compter deux fois la même alerte, on utilise `SET … NX`
(« écris seulement si la clé n'existe pas »). C'est l'anti-doublons.

Cassandra et Redis sont **facultatifs** : s'ils sont arrêtés (manque de mémoire), la détection continue.

### Étape 5 : tableau de bord Kibana (objectif 4)
`python kibana/build_dashboard.py` génère et importe le tableau de bord « IDS - Supervision en temps réel »
(rafraîchi toutes les 5 s) : 3 compteurs (flux analysés, alertes, latence moyenne), la courbe du trafic par
seconde, les alertes par type, les alertes dans le temps, les ports les plus visés, les dernières alertes.

### Étape 6 : évaluation (objectif 5)

| Script | Ce qu'il fait |
|---|---|
| `evaluation/run_campaign.py` | Rejoue 8 journées ou extraits l'un après l'autre et note les horaires |
| `evaluation/evaluate.py` | Compare les alertes aux étiquettes : taux de détection, fausses alertes, précision |
| `scripts/perf_test.ps1` + `evaluation/perf.py` | Rejoue à 1 000, 2 000, 5 000 et 10 000 flux/s : débit et latence |
| `evaluation/fault_test.py` | Tue Spark en plein rejeu, le relance, vérifie qu'aucun flux n'est perdu |
| `producer/synthetic_scan.py` | Fabrique un scan de ports pour tester la règle |
| `evaluation/make_report_tables.py` | Recopie automatiquement les résultats dans le rapport LaTeX |

**Comment on mesure la détection** (vocabulaire à maîtriser) :

| Cas | Fenêtre attaquée ? | Alerte ? | Nom |
|---|---|---|---|
| L'alarme sonne et c'est une attaque | oui | oui | **vrai positif** |
| L'alarme sonne pour rien | non | oui | **faux positif** (fausse alerte) |
| Une attaque passe sans alarme | oui | non | **faux négatif** (attaque manquée) |
| Rien à signaler, pas d'alarme | non | non | **vrai négatif** |

- **Taux de détection** (rappel) = vrais positifs ÷ (vrais positifs + faux négatifs)
- **Précision** = vrais positifs ÷ (vrais positifs + faux positifs)
- **Taux de fausses alertes** = faux positifs ÷ (faux positifs + vrais négatifs)

---

## 5. Les résultats à connaître par cœur

### Détection

Campagne de 8 rejeux à 1 000 flux/s (7 journées entières + un extrait du 20 février), 7,47 millions de flux.

| Attaque | Part des flux d'attaque détectés | Règle déclenchée |
|---|---|---|
| Force brute FTP, force brute SSH | **100 %** | BruteForce |
| DoS SlowHTTPTest | **100 %** | BruteForce |
| DDoS LOIC-UDP | **100 %** | DDoS/DoS |
| DoS GoldenEye | 83 % | DDoS/DoS |
| DDoS HOIC | 49 % | DDoS/DoS |
| Botnet | 35 % | DDoS/DoS |
| DDoS LOIC-HTTP | 16 % | DDoS/DoS |
| DoS Hulk | 13 % | DDoS/DoS |
| DoS Slowloris, attaques web, infiltration | 0 % | aucune |

- **262 alertes, dont 253 justes et 9 fausses** (précision 96,6 %) ; les fausses alertes viennent de pics de
  trafic normal les 22 et 28 février.
- **Latence des alertes** : médiane 3,0 s, 95e centile 5,6 s.

### Scan de ports (trafic synthétique)
1 000 ports balayés en 10 s par une même adresse : **3 alertes « PortScan »**, 97 % des flux du scan dans une
fenêtre en alerte, **0 fausse alerte** sur le trafic normal rejoué en même temps.

### Performance (90 s de trafic à chaque débit)

| Débit demandé | Flux envoyés | Flux comptés | Flux perdus | Latence médiane | Latence 95 % |
|---|---|---|---|---|---|
| 1 000 flux/s | 90 000 | 90 000 | **0** | 3,0 s | 6,2 s |
| 2 000 flux/s | 180 000 | 180 000 | **0** | 3,0 s | 8,1 s |
| 5 000 flux/s | 450 000 | 450 000 | **0** | 4,1 s | 12,5 s |
| ~10 000 flux/s | 754 166 | 754 166 | **0** | 3,4 s | 12,5 s |

À retenir : **l'objectif de 1 000 flux/s est dépassé 5 fois**. Vers 10 000 flux/s, Spark n'arrive plus à suivre
en direct sur ce poste (il traite environ 6 700 flux/s) : les flux attendent dans Kafka, puis sont tous traités.
C'est exactement le rôle de tampon de Kafka.

### Tolérance aux pannes
Spark tué brutalement (`kill -9`) après 40 s de rejeu, panne de 30 s pendant laquelle le producteur continue,
puis relance :

| Mesure | Valeur |
|---|---|
| Flux envoyés | 120 000 |
| Flux comptés à la fin | **120 000** |
| Flux perdus / comptés deux fois | **0 / 0** |
| Temps de reprise après la relance | **23,5 s** |

### Batch
16 233 002 lignes → 15 727 874 flux propres, 6,9 Go → 2,0 Go, en 16 min 27 s.

*Tous ces chiffres viennent des fichiers du dossier `reports/` : `evaluation.json`, `performance.json`,
`tolerance_pannes.json`, `rapport_nettoyage.json`.*

---

## 6. Comment tester le projet, pas à pas

> Toutes les commandes se tapent dans **PowerShell**, depuis le dossier du projet :
> `cd C:\Users\Poste1-PC\projets\ids-bigdata\ids-bigdata`
>
> Dans PowerShell, écrire `curl.exe` et non `curl`.

### Test 0 : prérequis (2 min)
```powershell
docker --version
python --version
python -m pip install -r requirements.txt
```
Docker Desktop doit être **démarré**. Arrêter les autres projets Docker gourmands (mémoire : environ 6 Go).

### Test 1 : vérifier le traitement batch (2 min)
```powershell
Get-Content reports\rapport_nettoyage.json
Get-Content reports\repartition_labels.csv
```
✔️ **Attendu** : `"rows_final": 15727874` et la liste des 15 étiquettes. Ouvrir aussi les images de `reports\`.

### Test 2 : vérifier le producteur sans Kafka (1 min)
```powershell
python producer/producer.py --dry-run --date 2018-02-14 --start-time 02:00 --limit 3
```
✔️ **Attendu** : des lignes JSON, chacune décrivant un flux.

### Test 3 : démarrer toute la chaîne (3 min)
```powershell
docker compose up -d
docker compose ps
```
La première fois seulement, créer les tables Cassandra (attendre que `cassandra` soit « healthy ») :
```powershell
docker compose exec cassandra cqlsh -f /schema/schema.cql
python kibana/build_dashboard.py
```

| Adresse | Ce qu'on doit voir |
|---|---|
| http://localhost:8080 | Spark : **1 worker** à l'état ALIVE |
| http://localhost:8090 | Kafka UI : topic `network-flows` avec 3 partitions |
| http://localhost:9200 | Elasticsearch : un texte avec `"number" : "8.17.0"` |
| http://localhost:5601 | Kibana (attendre 1 à 2 min) |

### Test 4 : détection en mode console (5 min) — le test le plus parlant
**Fenêtre 1** : lancer la détection (elle tourne en continu) :
```powershell
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --sink console --reset
```
Attendre la ligne `[detect] 3 requêtes démarrées`.

**Fenêtre 2** : rejouer une attaque de force brute SSH :
```powershell
python producer/producer.py --rate 1000 --date 2018-02-14 --start-time 02:00 --limit 60000
```
✔️ **Attendu** dans la fenêtre 1 :
```
ALERTE BruteForce  high  fenêtre 21:19:10-21:19:20 port 22  short_connections=5,913 (seuil 100)
       latence 1.2 s  [vérité terrain : 5913 flux d'attaque ['SSH-Bruteforce']]
```
**Comment lire cette ligne** : dans la fenêtre de 10 s, 5 913 connexions courtes vers SSH (port 22), seuil 100,
donc **alerte force brute**. La « vérité terrain » montre l'étiquette réelle : l'alerte est **juste**.

Autres attaques à essayer (fenêtre 2) :

| Attaque | Commande | Alerte attendue |
|---|---|---|
| Force brute FTP | `python producer/producer.py --date 2018-02-14 --start-time 10:32 --limit 40000` | BruteForce, port 21 |
| DoS Hulk | `python producer/producer.py --date 2018-02-16 --start-time 01:44 --limit 40000` | DDoS/DoS, port 80 |
| DDoS HOIC | `python producer/producer.py --date 2018-02-21 --start-time 02:10 --limit 60000` | DDoS/DoS, port 80 |
| Trafic normal seul | `python producer/producer.py --date 2018-02-14 --start-time 05:00 --limit 60000` | **aucune alerte** |

Arrêter la détection : **Ctrl+C** dans la fenêtre 1.

### Test 5 : détection complète avec les bases et Kibana (5 min)
**Fenêtre 1** : même commande, **sans** `--sink console` :
```powershell
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 spark/streaming/detect.py --reset
```
✔️ Au démarrage : `[cassandra] connecté au keyspace ids` et `[redis] connecté`.

**Fenêtre 2** : rejouer la force brute SSH (test 4), puis vérifier chaque base :
```powershell
curl.exe "localhost:9200/_cat/indices/ids-*?v"
docker compose exec cassandra cqlsh -e "SELECT alert_time, dst_port, severity, metric_value, threshold FROM ids.alerts_by_type WHERE alert_type='BruteForce' AND day=toDate(now()) LIMIT 5"
docker compose exec redis redis-cli HGETALL ids:counters:alerts
docker compose exec redis redis-cli HGETALL ids:traffic:current
```
Et ouvrir le tableau de bord : http://localhost:5601 → *Dashboards* → « IDS - Supervision en temps réel ».

### Test 6 : scan de ports synthétique (3 min)
La détection tourne (test 5). Dans deux fenêtres :
```powershell
python producer/producer.py --date 2018-02-14 --start-time 05:00 --limit 60000
python producer/synthetic_scan.py --ports 1000 --rate 100
```
✔️ **Attendu** : des alertes `PortScan` pour l'adresse `172.31.66.6` dans Kibana.

### Test 7 : reprise après une panne (5 min) — exigence de fiabilité
```powershell
python evaluation/fault_test.py
```
Le script fait tout : il lance un rejeu, tue Spark, le relance et compare.
✔️ **Attendu** : `"flux_perdus": 0` et `"flux_en_double": 0`.

### Test 8 : changer un seuil sans toucher au code (3 min) — exigence de paramétrage
1. Dans `config/detection_rules.yaml`, mettre `max_short_connections_per_window: 100000`.
2. Relancer la détection en mode console (test 4) et rejouer la force brute SSH.
3. ✔️ **Attendu** : plus aucune alerte force brute. **Remettre 100 après le test.**

### Test 9 : évaluation et performance (long)
```powershell
python evaluation/run_campaign.py --only 2018-02-14          # 14 min ; sans --only : environ 2 h
python evaluation/evaluate.py --runs reports/runs.json
powershell -ExecutionPolicy Bypass -File scripts\perf_test.ps1  # 12 min
```

### Tout arrêter
```powershell
docker compose down
```
Les données (`data/`) et le contenu des bases (volumes Docker) sont conservés.

### En cas de problème

| Symptôme | Solution |
|---|---|
| `port is already allocated` | Un autre programme utilise le port : arrêter l'autre projet (`docker ps`). |
| `NoBrokersAvailable` (producteur) | Kafka met environ 20 s à démarrer : attendre et relancer. |
| `[cassandra] indisponible` | Démarrer Cassandra et créer le schéma (test 3). Sinon la détection marche quand même. |
| Aucune alerte n'apparaît | Vérifier que le producteur envoie et que `--start-time` tombe pendant une attaque. |
| Rien dans Kibana | Élargir la période en haut à droite (*Last 15 minutes*). |
| Spark très lent ou `OutOfMemory` | Arrêter Cassandra, Redis et les autres projets Docker. |
| `docker compose build` : `CERTIFICATE_VERIFY_FAILED` | L'antivirus inspecte le HTTPS de Docker : voir le dépannage du README. |

---

## 7. Limites et perspectives

### Limites (à dire soi-même à la soutenance, avant qu'on le demande)
- Des règles à seuils détectent très bien les attaques **massives** (DDoS, force brute), mais pas les attaques
  **discrètes** (infiltration, attaques web, DoS lents) qui ressemblent à du trafic normal.
- Le trafic est **rejoué** à partir d'un enregistrement, pas capturé en direct. Le rejeu accélère le temps :
  les seuils sont calibrés pour 1 000 flux/s (`replay_rate` les adapte à un autre débit).
- Le jeu de données contient **des erreurs d'étiquetage** connues : le « corrigé » est imparfait.
- Les seuils sont calibrés et évalués sur le **même** jeu de données : sur un autre réseau, il faudrait recalibrer.
- **Aucun scan de ports étiqueté** dans le jeu de données : la règle n'est testée que sur du trafic fabriqué.
- Tout tourne sur **un seul poste** : on montre que l'architecture fonctionne, pas sa capacité maximale.

### Perspectives
- Ajouter un modèle de **machine learning** (Spark MLlib) dans le même flux, pour les attaques discrètes.
- Enrichir les règles : part de connexions échouées, entropie des adresses et des ports.
- Seuils **adaptatifs**, recalculés régulièrement et publiés dans Redis.
- Déployer sur une **vraie grappe** (plusieurs brokers Kafka, plusieurs workers Spark, Cassandra répliquée).
- Brancher une **capture réelle** (Zeek ou Suricata qui publie dans Kafka).
- **Réponse automatique** : un service abonné au topic `ids-alerts` qui bloque une adresse.

---

## 8. Préparer la soutenance

Le déroulé minute par minute de la démonstration est dans **[DEMO.md](DEMO.md)**.

### Le discours en 5 phrases
1. « Le problème : détecter une cyberattaque au milieu de millions de flux réseau, en quelques secondes. »
2. « La solution : une chaîne Big Data — Kafka pour recevoir, Spark pour calculer, trois bases NoSQL pour
   stocker, Kibana pour afficher — plus un traitement batch de l'historique. »
3. « La détection : des règles à seuils sur des fenêtres glissantes de 10 secondes, avec des seuils calibrés
   sur le trafic normal. »
4. « Les résultats : les attaques massives sont détectées en quelques secondes, avec peu de fausses alertes (9 sur 262),
   à 1 000 flux/s et jusqu'à 5 000 ; aucun flux perdu, même après une panne. »
5. « La limite : les attaques discrètes échappent aux seuils ; la suite logique est le machine learning. »

### Questions probables et réponses

| Question | Réponse |
|---|---|
| Pourquoi Kafka et pas directement Spark ? | Kafka garde les messages (6 h ici) : si Spark tombe, rien n'est perdu. Il découple la source du traitement. Test : 120 000 flux sur 120 000 après une panne. |
| Pourquoi Kafka et pas RabbitMQ ? | RabbitMQ supprime un message une fois consommé. Kafka est un journal qu'on peut relire : indispensable pour reprendre après une panne. |
| Pourquoi Spark et pas Flink ? | Flink a une latence plus faible, mais quelques secondes suffisent à un IDS, et Spark sert au batch **et** au streaming avec le même code. |
| Pourquoi Parquet ? | Format en colonnes compressé : 3,4 fois plus petit, et on ne lit que les colonnes utiles (10 sur 78). |
| Pourquoi trois bases NoSQL ? | Chacune pour un usage : Cassandra = historique (beaucoup d'écritures), Redis = état du moment (en mémoire), Elasticsearch = recherche pour Kibana. |
| Comment est modélisée Cassandra ? | Une table par requête. La clé de partition regroupe ce qu'on lit ensemble (par ex. type d'alerte + jour). Les alertes sont dupliquées dans deux tables : dénormalisation. |
| Comment avez-vous fixé les seuils ? | En mesurant le trafic normal de l'historique par fenêtres de 10 s, puis en plaçant le seuil au-dessus du maximum normal et sous le niveau des attaques. |
| Qu'est-ce qu'une fenêtre glissante ? | Une fenêtre de 10 s qui avance de 5 s : chaque flux est compté dans 2 fenêtres, on ne rate pas une attaque à cheval. |
| Et le watermark ? | Le délai d'attente des flux en retard (10 s). Au-delà, la fenêtre est fermée et sa mémoire libérée. |
| Qu'est-ce que « exactement une fois » ? | Lecture reprise au checkpoint (au moins une fois) + écritures idempotentes (identifiants fixes) = chaque flux compté une seule fois. |
| Utilisez-vous les étiquettes pour détecter ? | Jamais. Elles sont seulement recopiées dans les résultats pour vérifier après coup. |
| Utilisez-vous le machine learning ? | Non : des règles à seuils, explicables et rapides. Le ML est la perspective principale. L'état de l'art montre d'ailleurs que les scores de 99 % publiés sont obtenus hors ligne et sont discutés. |
| Pourquoi certaines attaques ne sont pas détectées ? | Elles génèrent peu de flux ou ressemblent au trafic normal : aucun seuil de volume n'est dépassé. C'est la limite connue des seuils. |
| Est-ce vraiment du temps réel ? | Du *quasi* temps réel : micro-lots de 2 s, alerte en quelques secondes. |
| Comment passer à l'échelle ? | Ajouter des workers Spark (le topic a 3 partitions lues en parallèle), des brokers Kafka, des nœuds Cassandra. Le code ne change pas. |
| Quelle est la différence avec Snort ou Suricata ? | Ce sont des sondes à signatures sur une machine, sans historique distribué. Notre projet est la couche d'analyse distribuée ; les deux sont complémentaires. |

---

## 9. Le rapport LaTeX

Le rapport est dans `rapport/` : `main.tex` (modèle, page de garde, bibliographie) et un fichier par chapitre
dans `rapport/chapitres/`.

| Chapitre | Contenu |
|---|---|
| Introduction générale | Contexte, plan |
| 1. Contexte général | Problématique, objectifs, notions, jeu de données |
| 2. Étude de l'existant et état de l'art | Outils existants et leur critique, travaux de recherche, technologies, positionnement |
| 3. Conception | Besoins, architecture, modélisation des données, règles, points critiques |
| 4. Réalisation | Environnement, batch, producteur, streaming, NoSQL, Kibana, difficultés |
| 5. Tests et évaluation | Protocole, détection, latence, performance, pannes, limites |
| Conclusion générale | Bilan, limites, perspectives |

**Pour le compiler sur TeXPage** : importer tout le dossier `rapport/` (avec `chapitres/` et `figures/`), choisir
le compilateur **pdfLaTeX**, compiler `main.tex` deux fois (table des matières et références).

**À compléter dans `main.tex`** (lignes « INFORMATIONS À MODIFIER ») : ton nom, ta classe, le nom de
l'encadrant(e), le nom complet de l'école, et le logo (`figures/logo_itbs.png`).

**Si tu refais une évaluation** : `python evaluation/make_report_tables.py` remet à jour automatiquement les
tableaux du chapitre 5 (`chapitres/resultats_generes.tex`).

---

## 10. Petit dictionnaire des mots techniques

| Mot | Explication simple |
|---|---|
| **Flux** (flow) | Une connexion entre deux machines, résumée en une ligne (durée, paquets, port…). |
| **Paquet** | Un petit morceau de données qui circule sur le réseau. Une connexion en contient plusieurs. |
| **Port** | Le « numéro de porte » d'un service : 22 = SSH, 21 = FTP, 80 = site web, 443 = site web sécurisé. |
| **IDS** | Système de détection d'intrusions. NIDS = sur le réseau, HIDS = sur une machine. |
| **SIEM** | Plateforme qui centralise les journaux et alertes de sécurité d'une entreprise. |
| **Batch** | Traitement d'un gros lot de données déjà enregistrées, en une fois. |
| **Streaming** | Traitement des données au fur et à mesure qu'elles arrivent. |
| **Architecture Lambda** | Architecture qui combine une partie batch et une partie temps réel. |
| **Kafka / topic** | Kafka est une file d'attente géante. Un *topic* est une file nommée (ici `network-flows`). |
| **Partition** | Un topic est découpé en partitions pour être lu par plusieurs machines en parallèle. |
| **Spark** | Moteur de calcul qui répartit le travail sur plusieurs processeurs ou machines. |
| **Micro-lot** | Petit paquet de données que Spark traite d'un coup (ici toutes les 2 s). |
| **Fenêtre glissante** | Un intervalle de temps (10 s) analysé d'un bloc, qui avance par pas de 5 s. |
| **Watermark** | Délai pendant lequel Spark attend les données en retard avant de clore une fenêtre. |
| **Checkpoint** | « Point de sauvegarde » de Spark, pour reprendre au bon endroit après une panne. |
| **Idempotent** | Une opération qu'on peut refaire sans changer le résultat (écrire deux fois = écrire une fois). |
| **Seuil** | La limite au-delà de laquelle on considère qu'il y a une attaque. |
| **Faux positif / fausse alerte** | Une alerte alors qu'il n'y avait pas d'attaque. |
| **Faux négatif / attaque manquée** | Une attaque réelle qui n'a déclenché aucune alerte. |
| **Taux de détection (rappel)** | % des fenêtres attaquées qui ont déclenché une alerte. |
| **Précision** | % des alertes qui correspondent à une vraie attaque. |
| **Latence** | Le temps entre l'arrivée d'une connexion et l'enregistrement de l'alerte. |
| **Débit** | Le nombre de connexions traitées par seconde. |
| **RTO** | Temps de reprise après une panne. |
| **Parquet** | Format de fichier compressé, rangé par colonnes, très rapide à relire. |
| **NoSQL** | Bases de données non relationnelles : clé-valeur (Redis), colonnes (Cassandra), documents (Elasticsearch, MongoDB), graphes. |
| **Dénormalisation** | Dupliquer volontairement des données dans plusieurs tables pour répondre vite, sans jointure. |
| **Keyspace** | L'équivalent d'une « base de données » dans Cassandra. |
| **Elasticsearch / index** | Base de recherche. Un *index* est l'équivalent d'une table. |
| **Kibana** | L'outil qui dessine des graphiques à partir d'Elasticsearch. |
| **Docker / conteneur** | Une « boîte » qui contient un logiciel prêt à fonctionner, identique sur tous les ordinateurs. |
| **Vérité terrain** | Les vraies étiquettes du jeu de données, utilisées pour corriger le système. |
