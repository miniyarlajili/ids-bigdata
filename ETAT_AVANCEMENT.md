# État d'avancement du projet — comparaison avec le cahier des charges

*Mise à jour du 02/12/2026 (semaine 6 sur 7 depuis le 23/10/2026). Projet terminé : il reste la soutenance.*

## 1. Résumé

| Objectif du cahier des charges | État | Avancement |
|---|---|---|
| 1. Batch Spark sur l'historique complet (~16 M flux) | ✅ Fait et exécuté (15,7 M flux propres, Parquet 2,0 Go, 16 min) | 100 % |
| 2. Simulation du trafic dans Kafka (≥ 1 000 flux/s) | ✅ 1 000, 2 000, 5 000 flux/s tenus sans perte ; limite du poste ~6 700 flux/s | 100 % |
| 3. Détection temps réel avec Spark Structured Streaming | ✅ Règles DDoS/DoS, force brute, scan de ports ; écriture vers Elasticsearch, Cassandra, Redis, Kafka | 100 % |
| 4. Tableau de bord Kibana | ✅ `kibana/dashboard.ndjson`, 8 éléments, rafraîchi toutes les 5 s | 100 % |
| 5. Évaluation (détection, fausses alertes, débit, latence) | ✅ Campagne de 8 rejeux, scripts `evaluation/`, résultats dans `reports/` | 100 % |
| Exigence : au moins 2 bases NoSQL | ✅ Cassandra (colonnes) + Redis (clé-valeur) + Elasticsearch (documents), alimentées en temps réel | 100 % |
| Exigence : fiabilité | ✅ Test de panne : 120 000 flux comptés sur 120 000, reprise en 23,5 s | 100 % |
| Exigence : paramétrage | ✅ `config/detection_rules.yaml`, mise à l'échelle automatique des seuils (`replay_rate`) | 100 % |
| Rapport | ✅ `rapport/` (5 chapitres, état de l'art de 45 références vérifiées), archive `rapport_texpage.zip` | 100 % |
| Démonstration | ⏳ À répéter : déroulé dans `docs/DEMO.md` | — |

---

## 2. Ce qui a été fait depuis le 14/11

### 2.1 Intégration NoSQL (bonus devenu complet)
- `spark/streaming/detect.py` écrit désormais, dans le même `foreachBatch` :
  - **Cassandra** : `traffic_by_window` (trafic par seconde), `alerts_by_type`, `alerts_by_port` (requêtes préparées, clés primaires idempotentes) ;
  - **Redis** : `ids:alerts:latest` (liste des 100 dernières alertes), `ids:counters:alerts`, `ids:traffic:current`, `ids:thresholds`, anti-doublons `SET NX` ;
  - **Kafka** : chaque nouvelle alerte publiée dans `ids-alerts`.
- Cassandra et Redis sont facultatifs : la détection continue sans eux (option `--no-nosql`).
- `scripts/load_daily_stats.py` remplit `ids.daily_stats` depuis le Parquet.
- Image Spark : clients `cassandra-driver` et `redis` ajoutés (`spark/Dockerfile`, wheels locaux dans `spark/wheels/` car l'antivirus du poste bloque PyPI depuis Docker).
- La détection attend Elasticsearch au démarrage (jusqu'à 2,5 min) au lieu d'échouer.

### 2.2 Tableau de bord Kibana
- `kibana/build_dashboard.py` génère et importe le tableau de bord ; export dans `kibana/dashboard.ndjson`.

### 2.3 Évaluation
- `producer/synthetic_scan.py` : scan de ports synthétique (absent du jeu de données) → règle testée : 3 alertes, 0 fausse alerte.
- `evaluation/run_campaign.py` + `evaluate.py` : campagne de 8 rejeux (7 journées entières + extrait du 20/02), taux de détection par attaque, matrice de confusion par fenêtre, latence.
- `scripts/perf_test.ps1` + `evaluation/perf.py` : 1 000 → 10 000 flux/s (`reports/performance.json`).
- `evaluation/fault_test.py` : panne brutale de Spark (`kill -9`) → `reports/tolerance_pannes.json`.
- `evaluation/make_report_tables.py` : injecte les résultats dans le rapport LaTeX (`rapport/chapitres/resultats_generes.tex`).

### 2.4 Rapport
- Chapitres 1 à 5 + conclusion, bibliographie de 45 références (vérifiées sur Crossref/DBLP/éditeurs), figures (architecture TikZ, captures Spark et Kibana, graphiques du batch).
- `scripts/make_texpage_zip.ps1` → `rapport_texpage.zip` à importer dans TeXPage.

---

## 3. Résultats clés

Voir `reports/` et le chapitre 5 du rapport. En résumé :
- **Batch** : 16 233 002 → 15 727 874 flux, 6,9 Go → 2,0 Go, 987 s.
- **Détection** (campagne complète de 8 rejeux, terminée le 11/12/2026, 7,47 M flux) : force brute FTP/SSH détectée à 100 % ; DoS/DDoS détectés pendant leurs pics (13 % à 100 % des flux selon l'attaque) ; 262 alertes dont 9 fausses (précision 96,6 %) ; les DoS lents (Slowloris) et les attaques discrètes (web, infiltration) échappent aux seuils — limite assumée des règles à seuils, discutée dans le rapport.
- **Latence des alertes** : médiane ≈ 3,0 s, 95e centile ≈ 5,6 s.
- **Débit** : 5 000 flux/s sans perte ; limite du worker (2 cœurs) ≈ 6 700 flux/s.
- **Panne** : 0 flux perdu, 0 doublon, reprise en 23,5 s.

---

## 3 bis. Ajout du 16/12/2026 : modèle de Machine Learning

Les règles à seuils ne voient pas les attaques lentes. Un modèle les complète :
- `spark/batch/train_model.py` : forêt aléatoire Spark MLlib (30 arbres, 29 colonnes, sans port ni adresse IP), entraînée en 93 s sur 70 % des flux, testée sur les 30 % restants (4,7 M de flux, découpage par blocs d'une minute) ;
- **résultat sur le jeu de test** (seuil de probabilité 0,9) : rappel 91,2 %, précision 99,3 %, 0,13 % de flux normaux classés à tort (`reports/ml_evaluation.json`) ;
- par attaque : DoS, DDoS, force brute, Bot ≥ 93 % ; Slowloris 82 % ; **infiltration et attaques web < 5 %** (limite du modèle, à dire en soutenance) ;
- `spark/streaming/detect.py` charge le modèle et émet une alerte `ML-Suspect` quand au moins 30 flux suspects visent un même port dans la fenêtre (et au moins 20 % des flux de ce port), si aucune règle n'a déjà alerté ;
- **essai en temps réel** (rejeu Slowloris du 15/02, 80 000 flux) : règles seules 1 fenêtre attaquée détectée sur 16, règles + ML 15 sur 16, 0 fausse alerte ; 100 000 flux de trafic normal : 0 alerte (`reports/ml_streaming_slowloris.json`). Ce rejeu contient des flux vus à l'apprentissage : le chiffre honnête pour le modèle seul reste celui du jeu de test ;
- la campagne complète de 8 rejeux n'a pas été refaite avec le modèle, et le rapport LaTeX ne contient pas encore cette partie.

---

## 4. Points d'attention pour la soutenance

1. **Mémoire** : Docker ≈ 6 Go ; arrêter les autres projets Docker (`repair_odoo`, `bigdata-neuf-2026-*`) avant la démonstration.
2. **Espace disque** : le poste est presque plein. Kafka conserve 6 h de messages ; `checkpoints/` et `logs/` peuvent être supprimés entre deux sessions.
3. **Démarrage** : `docker compose up -d`, attendre « healthy » pour Cassandra, puis `spark-submit ... detect.py --reset`. Le script attend Elasticsearch tout seul.
4. **Limites à dire soi-même** : seuils = attaques massives seulement ; étiquettes imparfaites (Liu et al. 2022) ; rejeu accéléré ; un seul nœud.
