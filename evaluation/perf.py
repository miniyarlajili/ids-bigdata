"""
Mesure de performance d'un rejeu : débit traité et latence, à partir de l'index ids-traffic
(un document par seconde : nombre de flux, heure du dernier flux, heure de traitement).

  débit    = nombre de flux comptés par Spark dans chaque seconde ;
  latence  = heure d'enregistrement du résultat - heure d'arrivée du dernier flux de la seconde.

Usage :
  python evaluation/perf.py --from 2026-12-01T10:00:00Z --to 2026-12-01T10:02:00Z --label "1000 flux/s"
Avec --append, le résultat est ajouté à reports/performance.json.
"""

import argparse
import json
import os
import sys
import urllib.request


def es_post(base, path, body):
    req = urllib.request.Request(f"{base}/{path}", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--from", dest="start", required=True)
    p.add_argument("--to", dest="end", required=True)
    p.add_argument("--label", default="")
    p.add_argument("--sent", type=int, help="nombre de flux envoyés par le producteur (contrôle des pertes)")
    p.add_argument("--append", default=None, help="fichier JSON où ajouter le résultat")
    args = p.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    body = {"size": 0, "query": {"range": {"window_start": {"gte": args.start, "lt": args.end}}},
            "aggs": {"flux": {"sum": {"field": "flows"}}, "secondes": {"value_count": {"field": "flows"}},
                     "debit": {"percentiles": {"field": "flows", "percents": [50, 95]}},
                     "debit_max": {"max": {"field": "flows"}},
                     "lat": {"percentiles": {"field": "latency_s", "percents": [50, 95, 99]}},
                     "lat_moy": {"avg": {"field": "latency_s"}}, "lat_max": {"max": {"field": "latency_s"}}}}
    a = es_post(args.es, "ids-traffic/_search", body)["aggregations"]
    rnd = lambda v, n=2: None if v is None else round(v, n)
    res = {"label": args.label, "debut": args.start, "fin": args.end,
           "flux_envoyes": args.sent, "flux_comptes": int(a["flux"]["value"]),
           "secondes": int(a["secondes"]["value"]),
           "debit_median_flux_s": rnd(a["debit"]["values"]["50.0"], 0),
           "debit_max_flux_s": rnd(a["debit_max"]["value"], 0),
           "latence_moyenne_s": rnd(a["lat_moy"]["value"]),
           "latence_mediane_s": rnd(a["lat"]["values"]["50.0"]),
           "latence_p95_s": rnd(a["lat"]["values"]["95.0"]),
           "latence_p99_s": rnd(a["lat"]["values"]["99.0"]),
           "latence_max_s": rnd(a["lat_max"]["value"])}
    if args.sent:
        res["flux_perdus"] = args.sent - res["flux_comptes"]
    print(json.dumps(res, indent=2, ensure_ascii=False))
    if args.append:
        data = json.load(open(args.append, encoding="utf-8")) if os.path.exists(args.append) else []
        data = [d for d in data if d["label"] != args.label] + [res]
        with open(args.append, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
