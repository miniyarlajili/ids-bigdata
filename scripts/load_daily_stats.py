"""
Charge dans Cassandra la répartition des flux par jour et par étiquette (table ids.daily_stats).

Les comptages sont calculés à partir du Parquet propre produit par le batch, enregistrés dans
reports/labels_par_jour.csv, puis insérés dans Cassandra avec cqlsh (dans le conteneur).

Usage (Cassandra démarrée, schéma créé) :
  python scripts/load_daily_stats.py
Vérification :
  docker compose exec cassandra cqlsh -e "SELECT * FROM ids.daily_stats WHERE day='2018-02-14'"
"""

import csv
import os
import subprocess
import sys
from collections import Counter

import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FLOWS = os.path.join(ROOT, "data", "processed", "flows")


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    rows = []
    for part in sorted(d for d in os.listdir(FLOWS) if d.startswith("date=")):
        day = part.split("=", 1)[1]
        labels = pq.read_table(os.path.join(FLOWS, part), columns=["label"])["label"]
        for label, n in sorted(Counter(labels.to_pylist()).items(), key=lambda kv: -kv[1]):
            rows.append((day, label, n))
        print(f"[stats] {day} : {len(labels):,} flux")

    path = os.path.join(ROOT, "reports", "labels_par_jour.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "label", "flows"])
        w.writerows(rows)
    print(f"[stats] {path} écrit ({len(rows)} lignes)")

    # INSERT = écriture idempotente : relancer le script remplace les mêmes lignes
    cql = "".join(f"INSERT INTO ids.daily_stats (day, label, flows) VALUES ('{d}', '{l}', {n});\n"
                  for d, l, n in rows)
    r = subprocess.run(["docker", "compose", "exec", "-T", "cassandra", "cqlsh"],
                       input=cql, text=True, cwd=ROOT, capture_output=True)
    if r.returncode != 0:
        raise SystemExit(f"[stats] cqlsh a échoué : {r.stderr.strip()}")
    print(f"[stats] {len(rows)} lignes insérées dans ids.daily_stats")


if __name__ == "__main__":
    main()
