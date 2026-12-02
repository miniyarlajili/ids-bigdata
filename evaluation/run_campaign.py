"""
Campagne d'évaluation : rejoue plusieurs journées (ou extraits) l'une après l'autre dans Kafka
et note l'heure de début et de fin de chaque rejeu dans reports/runs.json.
evaluation/evaluate.py utilise ensuite ce fichier pour donner un résultat par journée.

La détection (spark/streaming/detect.py) doit déjà tourner.

Usage :
  python evaluation/run_campaign.py                       # campagne par défaut (voir CAMPAIGN)
  python evaluation/run_campaign.py --only 2018-02-14 2018-02-16
  python evaluation/run_campaign.py --rate 2000           # relancer detect.py avec --replay-rate 2000
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# (nom, date, heure de départ, nombre maximum de flux) ; None = journée entière.
# Le 20/02 compte 7,9 millions de flux (plus de 2 h de rejeu) : on en rejoue un extrait
# d'un million de flux à partir de 10 h, heure à laquelle commence l'attaque DDoS LOIC-HTTP.
CAMPAIGN = [
    ("2018-02-14", "2018-02-14", None, None),      # FTP-BruteForce, SSH-Bruteforce
    ("2018-02-15", "2018-02-15", None, None),      # DoS GoldenEye, DoS Slowloris
    ("2018-02-16", "2018-02-16", None, None),      # DoS Hulk, DoS SlowHTTPTest
    ("2018-02-20-extrait", "2018-02-20", "10:00", 1000000),  # DDoS LOIC-HTTP
    ("2018-02-21", "2018-02-21", None, None),      # DDoS HOIC, DDoS LOIC-UDP
    ("2018-02-22", "2018-02-22", None, None),      # attaques web (force brute, XSS, injection SQL)
    ("2018-02-28", "2018-02-28", None, None),      # infiltration
    ("2018-03-02", "2018-03-02", None, None),      # botnet
]


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=1000)
    p.add_argument("--only", nargs="*", help="noms des rejeux à lancer (par défaut : tous)")
    p.add_argument("--out", default=os.path.join(ROOT, "reports", "runs.json"))
    p.add_argument("--pause", type=int, default=45,
                   help="secondes d'attente entre deux rejeux (les dernières fenêtres se ferment)")
    args = p.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    runs = json.load(open(args.out, encoding="utf-8")) if os.path.exists(args.out) else []
    for name, date, start_time, limit in CAMPAIGN:
        if args.only and name not in args.only:
            continue
        cmd = [sys.executable, os.path.join(ROOT, "producer", "producer.py"),
               "--input", os.path.join(ROOT, "data", "processed", "flows"),
               "--date", date, "--rate", str(args.rate)]
        if start_time:
            cmd += ["--start-time", start_time]
        if limit:
            cmd += ["--limit", str(limit)]
        print(f"\n[campagne] rejeu {name} à {args.rate} flux/s", flush=True)
        start, sent = now(), None
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, encoding="utf-8", errors="replace")
        last = time.time()
        for line in proc.stdout:
            m = re.search(r"terminé : ([\d\s,. ]+) flux", line)
            if m:
                sent = int(re.sub(r"\D", "", m.group(1)))
            if "terminé" in line or "jour" in line or time.time() - last > 120:
                print("   " + line.strip(), flush=True)
                last = time.time()
        if proc.wait() != 0:
            raise SystemExit(f"[campagne] le producteur a échoué pour {name}")
        time.sleep(args.pause)                  # laisse Spark traiter les dernières fenêtres
        runs = [r for r in runs if r["name"] != name]
        runs.append({"name": name, "date": date, "rate": args.rate, "flows_sent": sent,
                     "start": start, "end": now()})
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(runs, f, indent=2)
    print(f"\n[campagne] terminée, {len(runs)} rejeu(x) dans {args.out}")


if __name__ == "__main__":
    main()
