"""
Test de tolérance aux pannes : on arrête brutalement la détection Spark pendant un rejeu,
on la relance, puis on vérifie qu'aucun flux n'a été perdu ni compté deux fois.

Déroulé :
  1. la détection tourne ; le producteur envoie N flux à 1 000 flux/s ;
  2. après --kill-after secondes, le processus Spark est tué (kill -9 : panne brutale) ;
  3. le producteur continue : les flux s'accumulent dans Kafka pendant --downtime secondes ;
  4. la détection est relancée SANS --reset : elle repart de ses checkpoints ;
  5. on mesure le temps de reprise (RTO) = relance -> premier résultat enregistré,
     et on compare le nombre de flux comptés au nombre de flux envoyés.

Usage (services démarrés avec docker compose, depuis la racine du projet) :
  python evaluation/fault_test.py
Résultat : affichage + reports/tolerance_pannes.json
"""

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUBMIT = ("spark-submit --master spark://spark-master:7077 --executor-memory 1g "
          "--total-executor-cores 2 spark/streaming/detect.py {opts} "
          "> /opt/project/logs/detect_panne.log 2>&1")


def now():
    return datetime.now(timezone.utc)


def iso(t):
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def docker(*args):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True)


def start_detect(opts=""):
    docker("exec", "-d", "spark-master", "sh", "-c", SUBMIT.format(opts=opts))


def kill_detect():
    docker("exec", "-T", "spark-master", "pkill", "-9", "-f", "detect.py")


def es(path, body):
    req = urllib.request.Request(f"http://localhost:9200/{path}", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def counted(start):
    """Nombre de flux comptés par Spark depuis le début du test."""
    r = es("ids-traffic/_search", {"size": 0, "query": {"range": {"window_start": {"gte": iso(start)}}},
                                   "aggs": {"s": {"sum": {"field": "flows"}}}})
    return int(r["aggregations"]["s"]["value"])


def first_result_after(t, timeout=180):
    """Attend le premier document enregistré après l'instant t ; renvoie son heure."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = es("ids-traffic/_search", {"size": 1, "sort": [{"processed_at": "asc"}],
                                       "query": {"range": {"processed_at": {"gt": iso(t)}}}})
        hits = r["hits"]["hits"]
        if hits:
            return datetime.fromisoformat(hits[0]["_source"]["processed_at"])
        time.sleep(0.5)
    return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--flows", type=int, default=120000)
    p.add_argument("--rate", type=int, default=1000)
    p.add_argument("--kill-after", type=int, default=40, help="secondes de rejeu avant la panne")
    p.add_argument("--downtime", type=int, default=30, help="durée de la panne en secondes")
    args = p.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    os.makedirs(os.path.join(ROOT, "logs"), exist_ok=True)

    print("[panne] (re)démarrage de la détection")
    kill_detect()
    time.sleep(3)
    start_detect()
    time.sleep(45)

    start = now()
    print(f"[panne] rejeu de {args.flows:,} flux à {args.rate} flux/s")
    prod = subprocess.Popen([sys.executable, os.path.join(ROOT, "producer", "producer.py"),
                             "--input", os.path.join(ROOT, "data", "processed", "flows"),
                             "--date", "2018-02-14", "--start-time", "02:00",
                             "--rate", str(args.rate), "--limit", str(args.flows)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(args.kill_after)

    t_kill = now()
    before = counted(start)
    kill_detect()
    print(f"[panne] Spark tué à {iso(t_kill)} ({before:,} flux déjà comptés)")
    time.sleep(args.downtime)

    t_restart = now()
    start_detect()                      # sans --reset : reprise aux checkpoints
    print(f"[panne] Spark relancé à {iso(t_restart)}")
    t_first = first_result_after(t_restart)
    rto = (t_first - t_restart).total_seconds() if t_first else None
    print(f"[panne] premier résultat après la relance : {rto} s")

    prod.wait()
    total, stable = counted(start), 0   # attend que le compteur ne bouge plus (rattrapage terminé)
    t_end = time.time() + 300
    while stable < 5 and time.time() < t_end:
        time.sleep(3)
        new = counted(start)
        stable, total = (stable + 1, new) if new == total else (0, new)
        if total >= args.flows and stable >= 2:
            break
    t_caught_up = now()

    res = {"flux_envoyes": args.flows, "debit_flux_s": args.rate,
           "flux_comptes_avant_panne": before,
           "duree_panne_s": round((t_restart - t_kill).total_seconds(), 1),
           "temps_de_reprise_rto_s": round(rto, 1) if rto else None,
           "indisponibilite_totale_s": round((t_first - t_kill).total_seconds(), 1) if t_first else None,
           "flux_comptes_final": total,
           "flux_perdus": args.flows - total if total <= args.flows else 0,
           "flux_en_double": total - args.flows if total > args.flows else 0,
           "debut": iso(start), "fin": iso(t_caught_up)}
    print(json.dumps(res, indent=2, ensure_ascii=False))
    with open(os.path.join(ROOT, "reports", "tolerance_pannes.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
