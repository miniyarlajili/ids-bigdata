"""
Évaluation de la détection : compare les alertes aux étiquettes du jeu de données.

Pendant le streaming, detect.py recopie dans chaque document la vérité terrain
(attack_flows, attack_labels) sans jamais l'utiliser dans les règles. Ce script relit
ces documents dans Elasticsearch et calcule, à deux niveaux :

  1. par fenêtre de 10 s ET par port de destination (index ids-ports), pour chaque type d'attaque :
       - fenêtres attaquées, fenêtres détectées  -> taux de détection par fenêtre ;
       - flux d'attaque situés dans une fenêtre en alerte -> taux de détection par flux ;
  2. par fenêtre de temps (tous ports confondus) : matrice de confusion complète
       vrai positif  = fenêtre attaquée avec alerte      faux positif = fenêtre normale avec alerte
       faux négatif  = fenêtre attaquée sans alerte      vrai négatif = fenêtre normale sans alerte
     d'où le taux de détection (rappel), la précision, le F1 et le taux de fausses alertes.

Le résultat global est aussi recalculé sans les alertes du modèle de Machine Learning
(« ML-Suspect ») : la comparaison « règles seules » / « règles + ML » montre ce que le modèle apporte.

Usage :
  python evaluation/evaluate.py                         # tout ce qui est dans Elasticsearch
  python evaluation/evaluate.py --runs reports/runs.json   # + un tableau par rejeu (campagne)
  python evaluation/evaluate.py --from 2026-12-01T10:00:00Z --to 2026-12-01T11:00:00Z
Résultats : affichage + reports/evaluation.json + reports/evaluation_par_attaque.csv
"""

import argparse
import csv
import json
import os
import sys
import urllib.request
from collections import defaultdict


ML_ALERT = "ML-Suspect"   # type d'alerte émis par le modèle de Machine Learning (detect.py)


def es_post(base: str, path: str, body: dict) -> dict:
    req = urllib.request.Request(f"{base}/{path}", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def fetch_all(base, index, fields, query, sort):
    """Lit tous les documents d'un index (pagination search_after)."""
    docs, after = [], None
    while True:
        body = {"size": 5000, "_source": fields, "query": query, "sort": sort}
        if after:
            body["search_after"] = after
        hits = es_post(base, f"{index}/_search", body)["hits"]["hits"]
        if not hits:
            return docs
        docs += [h["_source"] for h in hits]
        after = hits[-1]["sort"]


def time_query(start=None, end=None, extra=None):
    must = list(extra or [])
    if start or end:
        rng = {}
        if start:
            rng["gte"] = start
        if end:
            rng["lt"] = end
        must.append({"range": {"window_start": rng}})
    return {"bool": {"must": must}} if must else {"match_all": {}}


def ratio(a, b):
    return round(a / b, 4) if b else None


def evaluate(ports, scans):
    """ports : documents ids-ports ; scans : alertes de scan de ports (par adresse source)."""
    per_label = defaultdict(lambda: {"fenetres_attaquees": 0, "fenetres_detectees": 0,
                                     "flux_attaque": 0, "flux_attaque_detectes": 0, "regles": set()})
    per_rule = defaultdict(lambda: {"alertes": 0, "justes": 0, "fausses": 0})
    windows = defaultdict(lambda: {"attack": False, "alert": False})
    false_alerts = []

    # Un scan de ports est détecté par adresse source (pas par port) : dans une fenêtre où cette
    # alerte existe, les flux étiquetés « scan » sont considérés comme détectés
    scan_windows = {a["window_start"] for a in scans}

    for d in ports:
        attacked = (d.get("attack_flows") or 0) > 0
        alert = d.get("alert_type")
        if (not alert and d["window_start"] in scan_windows
                and any("scan" in l.lower() for l in d.get("attack_labels") or [])):
            alert = "PortScan"
            windows[d["window_start"]]["alert"] = True
            for label in d["attack_labels"]:
                s = per_label[label]
                s["fenetres_attaquees"] += 1
                s["flux_attaque"] += d["attack_flows"]
                s["fenetres_detectees"] += 1
                s["flux_attaque_detectes"] += d["attack_flows"]
                s["regles"].add(alert)
            windows[d["window_start"]]["attack"] = True
            continue
        w = windows[d["window_start"]]
        w["attack"] |= attacked
        w["alert"] |= bool(alert)
        for label in d.get("attack_labels") or []:
            s = per_label[label]
            s["fenetres_attaquees"] += 1
            s["flux_attaque"] += d["attack_flows"]
            if alert:
                s["fenetres_detectees"] += 1
                s["flux_attaque_detectes"] += d["attack_flows"]
                s["regles"].add(alert)
        if alert:
            r = per_rule[alert]
            r["alertes"] += 1
            r["justes" if attacked else "fausses"] += 1
            if not attacked:
                false_alerts.append({k: d.get(k) for k in
                                     ("window_start", "dst_port", "alert_type", "flows", "short_flows")})

    # Scan de ports : l'alerte porte sur une adresse source, la vérité terrain est dans l'alerte
    for a in scans:
        attacked = (a.get("attack_flows") or 0) > 0
        windows[a["window_start"]]["alert"] = True
        windows[a["window_start"]]["attack"] |= attacked
        r = per_rule["PortScan"]
        r["alertes"] += 1
        r["justes" if attacked else "fausses"] += 1
        if not attacked:
            false_alerts.append({"window_start": a["window_start"], "src_ip": a.get("src_ip"),
                                 "alert_type": "PortScan", "distinct_ports": a.get("metric_value")})

    labels = []
    for label, s in sorted(per_label.items(), key=lambda kv: -kv[1]["flux_attaque"]):
        labels.append({"attaque": label, **{k: v for k, v in s.items() if k != "regles"},
                       "taux_detection_fenetres": ratio(s["fenetres_detectees"], s["fenetres_attaquees"]),
                       "taux_detection_flux": ratio(s["flux_attaque_detectes"], s["flux_attaque"]),
                       "regles": ", ".join(sorted(s["regles"])) or "-"})
    rules = [{"regle": k, **v, "precision": ratio(v["justes"], v["alertes"])}
             for k, v in sorted(per_rule.items())]

    tp = sum(1 for w in windows.values() if w["attack"] and w["alert"])
    fp = sum(1 for w in windows.values() if not w["attack"] and w["alert"])
    fn = sum(1 for w in windows.values() if w["attack"] and not w["alert"])
    tn = sum(1 for w in windows.values() if not w["attack"] and not w["alert"])
    precision, recall = ratio(tp, tp + fp), ratio(tp, tp + fn)
    f1 = round(2 * precision * recall / (precision + recall), 4) if precision and recall else None
    return {"par_attaque": labels, "par_regle": rules,
            "fenetres": {"total": len(windows), "vrais_positifs": tp, "faux_positifs": fp,
                         "faux_negatifs": fn, "vrais_negatifs": tn,
                         "taux_detection": recall, "precision": precision, "f1": f1,
                         "taux_fausses_alertes": ratio(fp, fp + tn)},
            "fausses_alertes": false_alerts[:50]}


def without_ml(ports):
    """Les mêmes documents, comme si le modèle ML n'avait donné aucune alerte (règles seules)."""
    return [{**d, "alert_type": None} if d.get("alert_type") == ML_ALERT else d for d in ports]


def compare(with_ml, rules_only):
    """Tableau règles seules / règles + ML sur les fenêtres de temps."""
    keys = ["vrais_positifs", "faux_positifs", "faux_negatifs", "taux_detection", "precision", "f1",
            "taux_fausses_alertes"]
    return {"regles_seules": {k: rules_only["fenetres"][k] for k in keys},
            "regles_et_ml": {k: with_ml["fenetres"][k] for k in keys}}


def pct(v):
    return "   -  " if v is None else f"{v * 100:5.1f}%"


def show(title, res):
    print(f"\n=== {title} ===")
    if not res["fenetres"]["total"]:
        print("  aucune donnée")
        return
    print(f"{'Attaque':<26}{'Fen. att.':>10}{'Détectées':>10}{'Taux fen.':>10}"
          f"{'Flux att.':>11}{'Taux flux':>10}  Règle déclenchée")
    for r in res["par_attaque"]:
        print(f"{r['attaque']:<26}{r['fenetres_attaquees']:>10,}{r['fenetres_detectees']:>10,}"
              f"{pct(r['taux_detection_fenetres']):>10}{r['flux_attaque']:>11,}"
              f"{pct(r['taux_detection_flux']):>10}  {r['regles']}")
    for r in res["par_regle"]:
        print(f"  règle {r['regle']:<11}: {r['alertes']:,} alertes, {r['justes']:,} justes, "
              f"{r['fausses']:,} fausses (précision {pct(r['precision']).strip()})")
    f = res["fenetres"]
    print(f"  fenêtres de temps : {f['total']:,} | VP {f['vrais_positifs']:,}  FP {f['faux_positifs']:,}  "
          f"FN {f['faux_negatifs']:,}  VN {f['vrais_negatifs']:,}")
    print(f"  taux de détection {pct(f['taux_detection']).strip()}, précision {pct(f['precision']).strip()}, "
          f"F1 {f['f1']}, taux de fausses alertes {pct(f['taux_fausses_alertes']).strip()}")


def load(base, start=None, end=None):
    ports = fetch_all(base, "ids-ports",
                      ["window_start", "dst_port", "flows", "short_flows", "attack_flows",
                       "attack_labels", "alert_type"],
                      time_query(start, end), [{"window_start": "asc"}, {"dst_port": "asc"}])
    scans = fetch_all(base, "ids-alerts", ["window_start", "src_ip", "attack_flows", "metric_value"],
                      time_query(start, end, [{"term": {"alert_type": "PortScan"}}]),
                      [{"window_start": "asc"}, {"alert_id": "asc"}])
    return ports, scans


def latency(base, start=None, end=None, ranges=None):
    query = time_query(start, end)
    if ranges:        # plusieurs périodes (une par rejeu)
        query = {"bool": {"should": [{"range": {"window_start": {"gte": a, "lt": b}}} for a, b in ranges],
                          "minimum_should_match": 1}}
    body = {"size": 0, "query": query,
            "aggs": {"n": {"value_count": {"field": "latency_s"}},
                     "moy": {"avg": {"field": "latency_s"}}, "max": {"max": {"field": "latency_s"}},
                     "p": {"percentiles": {"field": "latency_s", "percents": [50, 95, 99]}}}}
    a = es_post(base, "ids-alerts/_search", body)["aggregations"]
    rnd = lambda v: None if v is None else round(v, 2)
    return {"alertes": int(a["n"]["value"]), "moyenne_s": rnd(a["moy"]["value"]),
            "mediane_s": rnd(a["p"]["values"]["50.0"]), "p95_s": rnd(a["p"]["values"]["95.0"]),
            "p99_s": rnd(a["p"]["values"]["99.0"]), "max_s": rnd(a["max"]["value"])}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--from", dest="start", help="début (ISO, UTC), ex. 2026-12-01T10:00:00Z")
    p.add_argument("--to", dest="end", help="fin (ISO, UTC)")
    p.add_argument("--runs", help="fichier JSON de la campagne (evaluation/run_campaign.py)")
    p.add_argument("--out", default="reports")
    args = p.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    start, end = args.start, args.end
    runs = json.load(open(args.runs, encoding="utf-8")) if args.runs else []
    if runs and not start:                      # la campagne fixe la période évaluée
        start, end = min(r["start"] for r in runs), max(r["end"] for r in runs)

    result = {"periode": {"debut": start, "fin": end}, "par_rejeu": []}
    ports_all, scans_all = [], []
    for r in runs:
        ports, scans = load(args.es, r["start"], r["end"])
        ports_all += ports
        scans_all += scans
        res = evaluate(ports, scans)
        result["par_rejeu"].append({**r, **res})
        show(f"Rejeu {r['name']} ({r.get('flows_sent', '?'):,} flux)", res)
    if runs:          # global = réunion des périodes des rejeux (les essais entre deux rejeux sont exclus)
        result["global"] = evaluate(ports_all, scans_all)
        rules_only = evaluate(without_ml(ports_all), scans_all)
        result["latence_alertes"] = latency(args.es, ranges=[(r["start"], r["end"]) for r in runs])
    else:
        ports_all, scans_all = load(args.es, start, end)
        result["global"] = evaluate(ports_all, scans_all)
        rules_only = evaluate(without_ml(ports_all), scans_all)
        result["latence_alertes"] = latency(args.es, start, end)
    show("Résultat global", result["global"])
    if any(d.get("alert_type") == ML_ALERT for d in ports_all):
        result["apport_du_ml"] = compare(result["global"], rules_only)
        result["apport_du_ml"]["par_attaque_regles_seules"] = rules_only["par_attaque"]
        print("\n=== Apport du modèle de Machine Learning (fenêtres de temps) ===")
        for name, f in (("règles seules", result["apport_du_ml"]["regles_seules"]),
                        ("règles + ML", result["apport_du_ml"]["regles_et_ml"])):
            print(f"  {name:<14}: VP {f['vrais_positifs']:,}  FP {f['faux_positifs']:,}  FN {f['faux_negatifs']:,}"
                  f"  détection {pct(f['taux_detection']).strip()}, précision {pct(f['precision']).strip()}, F1 {f['f1']}")
    lat = result["latence_alertes"]
    print(f"\nLatence des alertes ({lat['alertes']:,}) : moyenne {lat['moyenne_s']} s, médiane {lat['mediane_s']} s, "
          f"95e centile {lat['p95_s']} s, maximum {lat['max_s']} s")

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "evaluation.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)
    with open(os.path.join(args.out, "evaluation_par_attaque.csv"), "w", newline="", encoding="utf-8") as f:
        rows = result["global"]["par_attaque"]
        if rows:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
    print(f"\n[evaluation] résultats écrits dans {args.out}/evaluation.json et evaluation_par_attaque.csv")


if __name__ == "__main__":
    main()
