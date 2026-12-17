"""
Entraînement d'un modèle de Machine Learning (Random Forest, Spark MLlib) qui classe
chaque flux réseau : normal ou attaque.

Pourquoi : les règles à seuils ne voient que les attaques massives (DDoS, force brute).
Les attaques lentes ou discrètes (Slowloris, SlowHTTPTest, Bot...) restent sous les seuils.
Le modèle regarde la forme de chaque flux (durées, tailles, drapeaux TCP) et non le volume.

Étapes :
  1. lecture du Parquet propre (data/processed/flows, 15,7 M de flux étiquetés) ;
  2. découpage apprentissage / test par blocs d'une minute (70 % / 30 %) : tous les flux
     d'une même minute vont du même côté, pour que le test ne contienne pas des flux
     presque identiques à ceux de l'apprentissage ;
  3. rééquilibrage : le trafic normal (85 % des flux) et les grosses attaques sont
     sous-échantillonnés, sinon le modèle ignorerait les attaques rares ;
  4. entraînement d'une forêt aléatoire ;
  5. évaluation sur TOUT le jeu de test (proportions réelles) : rappel par attaque,
     taux de fausses alertes, précision, pour plusieurs seuils de probabilité ;
  6. sauvegarde du modèle (models/rf_flows) et des résultats (reports/ml_*).

Les colonnes utilisées (features) sont lues dans config/detection_rules.yaml (rules.ml_model.features) :
ce sont les mêmes que celles envoyées par le producteur et lues par la détection temps réel.
Le port de destination et les adresses IP ne sont PAS utilisés : le modèle apprendrait
« tel port = attaque » ou « telle machine = attaquant », ce qui ne se généralise pas.

Lancement (Cassandra, Elasticsearch et Kibana arrêtés pour libérer la mémoire) :
  docker compose exec spark-master spark-submit --master spark://spark-master:7077 \
      --driver-memory 1g --executor-memory 2500m spark/batch/train_model.py
"""

import argparse
import csv
import json
import os
import time

import yaml
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

THRESHOLDS = [0.5, 0.7, 0.8, 0.9, 0.95]   # seuils de probabilité évalués


def clean(col_name: str):
    """Valeur numérique sûre pour le modèle : vide, NaN ou infini -> 0."""
    c = F.col(col_name).cast("double")
    return (F.when(c.isNull() | F.isnan(c) | c.isin(float("inf"), float("-inf")), F.lit(0.0))
             .otherwise(c).alias(col_name))


def ratio(a, b):
    return round(a / b, 4) if b else None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", default="/opt/project/config/detection_rules.yaml")
    p.add_argument("--input", default="/opt/project/data/processed/flows")
    p.add_argument("--model", help="dossier du modèle (par défaut : rules.ml_model.model_path du YAML)")
    p.add_argument("--reports", default="/opt/project/reports")
    p.add_argument("--max-benign", type=int, default=600000, help="flux normaux gardés pour l'apprentissage")
    p.add_argument("--max-per-attack", type=int, default=100000, help="flux gardés par type d'attaque")
    p.add_argument("--trees", type=int, default=30)
    p.add_argument("--depth", type=int, default=10)
    args = p.parse_args()

    with open(args.config, encoding="utf-8") as f:
        ml = yaml.safe_load(f)["rules"]["ml_model"]
    features = ml["features"]
    model_path = args.model or ml["model_path"]

    spark = (SparkSession.builder.appName("IDS-train-model")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 8)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    # ---------------------------------------------------------------- 1-2. lecture et découpage
    minute = F.date_trunc("minute", F.col("timestamp"))
    data = (spark.read.parquet(args.input)
            .select("timestamp", "label", *[clean(c) for c in features])
            .withColumn("target", (F.col("label") != "Benign").cast("double"))
            .withColumn("is_test", (F.abs(F.hash(minute)) % 10 >= 7)))
    train, test = data.filter(~F.col("is_test")), data.filter(F.col("is_test"))

    counts = {(r["label"], r["is_test"]): r["count"]
              for r in data.groupBy("label", "is_test").count().collect()}
    labels = sorted({l for l, _ in counts})
    print(f"[train] {sum(counts.values()):,} flux, {len(labels)} étiquettes, {len(features)} colonnes")

    # ---------------------------------------------------------------- 3. rééquilibrage
    fractions = {}
    for label in labels:
        n = counts.get((label, False), 0)
        cap = args.max_benign if label == "Benign" else args.max_per_attack
        fractions[label] = min(1.0, cap / n) if n else 0.0
    sample = train.sampleBy("label", fractions, seed=42)

    # ---------------------------------------------------------------- 4. entraînement
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=features, outputCol="features"),
        RandomForestClassifier(labelCol="target", featuresCol="features",
                               numTrees=args.trees, maxDepth=args.depth,
                               subsamplingRate=0.7, seed=42),
    ])
    t1 = time.time()
    model = pipeline.fit(sample)
    train_s = round(time.time() - t1, 1)
    model.write().overwrite().save(model_path)
    print(f"[train] modèle entraîné en {train_s} s, sauvegardé dans {model_path}")

    # ---------------------------------------------------------------- 5. évaluation
    proba = vector_to_array(F.col("probability"))[1]
    scored = model.transform(test).withColumn("p", proba)
    aggs = [F.count(F.lit(1)).alias("n")]
    aggs += [F.sum((F.col("p") >= t).cast("int")).alias(f"t{int(t * 100)}") for t in THRESHOLDS]
    rows = {r["label"]: r.asDict() for r in scored.groupBy("label").agg(*aggs).collect()}

    by_threshold = []
    for t in THRESHOLDS:
        k = f"t{int(t * 100)}"
        benign = rows.get("Benign", {"n": 0, k: 0})
        fp, tn = benign[k], benign["n"] - benign[k]
        tp = sum(r[k] for l, r in rows.items() if l != "Benign")
        fn = sum(r["n"] - r[k] for l, r in rows.items() if l != "Benign")
        prec, rec = ratio(tp, tp + fp), ratio(tp, tp + fn)
        by_threshold.append({
            "seuil_probabilite": t, "vrais_positifs": tp, "faux_positifs": fp,
            "faux_negatifs": fn, "vrais_negatifs": tn,
            "rappel": rec, "precision": prec,
            "f1": round(2 * prec * rec / (prec + rec), 4) if prec and rec else None,
            "taux_fausses_alertes": ratio(fp, fp + tn)})

    per_attack = []
    for label in sorted(rows, key=lambda l: -rows[l]["n"]):
        r = rows[label]
        line = {"etiquette": label,
                "flux_apprentissage": int(round(counts.get((label, False), 0) * fractions[label])),
                "flux_test": r["n"]}
        for t in THRESHOLDS:
            # pour le trafic normal, c'est la part de flux classés à tort « attaque »
            line[f"classes_attaque_seuil_{t}"] = ratio(r[f"t{int(t * 100)}"], r["n"])
        per_attack.append(line)

    importances = sorted(zip(features, model.stages[-1].featureImportances.toArray().tolist()),
                         key=lambda kv: -kv[1])

    result = {
        "modele": {"type": "RandomForestClassifier (Spark MLlib)", "arbres": args.trees,
                   "profondeur": args.depth, "colonnes": features, "chemin": model_path},
        "donnees": {"flux_total": sum(counts.values()),
                    "flux_apprentissage_avant_echantillonnage": sum(v for (l, t), v in counts.items() if not t),
                    "flux_test": sum(v for (l, t), v in counts.items() if t),
                    "decoupage": "par blocs d'une minute, 70 % apprentissage / 30 % test",
                    "max_flux_normaux": args.max_benign, "max_flux_par_attaque": args.max_per_attack},
        "duree_entrainement_s": train_s,
        "duree_totale_s": None,
        "par_seuil": by_threshold,
        "par_etiquette": per_attack,
        "importance_colonnes": [{"colonne": c, "importance": round(v, 4)} for c, v in importances],
    }

    # ---------------------------------------------------------------- 6. résultats
    print(f"\n{'Seuil':>6}{'Rappel':>9}{'Précision':>11}{'F1':>8}{'Fausses alertes':>17}")
    for b in by_threshold:
        print(f"{b['seuil_probabilite']:>6}{b['rappel']:>9}{b['precision']:>11}{b['f1']:>8}"
              f"{b['taux_fausses_alertes']:>17}")
    print(f"\n{'Étiquette':<28}{'Test':>10}  part classée « attaque » (seuils {THRESHOLDS})")
    for l in per_attack:
        print(f"{l['etiquette']:<28}{l['flux_test']:>10,}  "
              + "  ".join(f"{l[f'classes_attaque_seuil_{t}']:.4f}" for t in THRESHOLDS))
    print("\nColonnes les plus utiles :", ", ".join(f"{c} ({v:.2f})" for c, v in importances[:8]))

    os.makedirs(args.reports, exist_ok=True)
    result["duree_totale_s"] = round(time.time() - t0, 1)
    with open(os.path.join(args.reports, "ml_evaluation.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)
    with open(os.path.join(args.reports, "ml_evaluation_par_attaque.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(per_attack[0]))
        w.writeheader()
        w.writerows(per_attack)

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    top = importances[:15][::-1]
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.barh([c for c, _ in top], [v for _, v in top], color="#2a6f97")
    ax.set_xlabel("Importance dans la forêt aléatoire")
    ax.set_title("Colonnes les plus utiles au modèle")
    fig.tight_layout()
    fig.savefig(os.path.join(args.reports, "ml_importance_colonnes.png"), dpi=120)

    print(f"\n[train] terminé en {result['duree_totale_s']} s — résultats dans {args.reports}/ml_evaluation.json, "
          "ml_evaluation_par_attaque.csv, ml_importance_colonnes.png")
    spark.stop()


if __name__ == "__main__":
    main()
