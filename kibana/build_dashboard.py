"""
Génère le tableau de bord Kibana du projet et l'importe dans Kibana.

Produit kibana/dashboard.ndjson (livrable : tableau de bord exporté), qui contient :
  - 3 vues de données (data views) : ids-traffic, ids-ports, ids-alerts ;
  - 7 visualisations Lens + 1 tableau des dernières alertes ;
  - le tableau de bord "IDS - Supervision en temps réel" (rafraîchi toutes les 5 s) ;
  - le tableau de bord "IDS - Modèle de Machine Learning" : ce que voit le modèle (flux suspects)
    comparé à la vérité terrain, ports visés, alertes "ML-Suspect".

Usage (Kibana lancé avec docker compose) :
  python kibana/build_dashboard.py                 # génère et importe
  python kibana/build_dashboard.py --no-import     # génère seulement le fichier
Import manuel : Kibana → Stack Management → Saved Objects → Import → dashboard.ndjson
"""

import argparse
import json
import os
import urllib.request
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
DASHBOARD_ID = "ids-dashboard"
ML_DASHBOARD_ID = "ids-ml-dashboard"
ML_QUERY = 'alert_type : "ML-Suspect"'     # alertes émises par le modèle (detect.py)


# ---------------------------------------------------------------- briques Lens
def col_date(field="window_start"):
    return {"label": field, "dataType": "date", "operationType": "date_histogram",
            "sourceField": field, "isBucketed": True, "scale": "interval",
            "params": {"interval": "auto", "includeEmptyRows": True}}


def col_metric(op, field, label):
    return {"label": label, "customLabel": True, "dataType": "number", "operationType": op,
            "sourceField": field, "isBucketed": False, "scale": "ratio",
            "params": {"emptyAsNull": True}}


def col_count(label):
    return {"label": label, "customLabel": True, "dataType": "number", "operationType": "count",
            "sourceField": "___records___", "isBucketed": False, "scale": "ratio",
            "params": {"emptyAsNull": True}}


def col_terms(field, order_col, size, label, data_type="string"):
    return {"label": label, "customLabel": True, "dataType": data_type, "operationType": "terms",
            "sourceField": field, "isBucketed": True, "scale": "ordinal",
            "params": {"size": size, "orderBy": {"type": "column", "columnId": order_col},
                       "orderDirection": "desc", "otherBucket": False, "missingBucket": False}}


def lens(obj_id, title, index, vis_type, columns, visualization, query=""):
    return {
        "type": "lens", "id": obj_id,
        # format Lens actuel ("formBased") : sans ce numéro, Kibana tenterait une conversion depuis un ancien format
        "typeMigrationVersion": "8.9.0", "coreMigrationVersion": "8.8.0",
        "attributes": {
            "title": title, "visualizationType": vis_type,
            "state": {
                "datasourceStates": {"formBased": {"layers": {"l1": {
                    "columns": columns, "columnOrder": list(columns), "incompleteColumns": {}}}}},
                "visualization": visualization,
                "query": {"query": query, "language": "kuery"}, "filters": [],
            },
        },
        "references": [{"type": "index-pattern", "id": index,
                        "name": "indexpattern-datasource-layer-l1"}],
    }


def xy(series_type, x, accessors, split=None):
    layer = {"layerId": "l1", "layerType": "data", "seriesType": series_type,
             "xAccessor": x, "accessors": accessors}
    if split:
        layer["splitAccessor"] = split
    return {"legend": {"isVisible": True, "position": "bottom"}, "valueLabels": "hide",
            "preferredSeriesType": series_type, "layers": [layer]}


def metric(acc):
    return {"layerId": "l1", "layerType": "data", "metricAccessor": acc}


# ---------------------------------------------------------------- objets
def build_objects():
    objs = []
    for idx, name in [("ids-traffic", "IDS - trafic par seconde"),
                      ("ids-ports", "IDS - indicateurs par port"),
                      ("ids-alerts", "IDS - alertes")]:
        objs.append({"type": "index-pattern", "id": idx,
                     "attributes": {"title": idx, "name": name, "timeFieldName": "window_start"},
                     "references": []})

    objs += [
        lens("ids-m-flows", "Flux analysés", "ids-traffic", "lnsMetric",
             {"m": col_metric("sum", "flows", "Flux analysés")}, metric("m")),
        lens("ids-m-alerts", "Alertes", "ids-alerts", "lnsMetric",
             {"m": col_count("Alertes")}, metric("m")),
        lens("ids-m-latency", "Latence moyenne (s)", "ids-traffic", "lnsMetric",
             {"m": col_metric("average", "latency_s", "Latence moyenne (s)")}, metric("m")),
        lens("ids-traffic-line", "Trafic par seconde", "ids-traffic", "lnsXY",
             {"t": col_date(),
              "f": col_metric("average", "flows", "Flux / seconde"),
              "a": col_metric("average", "attack_flows", "dont flux d'attaque (vérité terrain)")},
             xy("line", "t", ["f", "a"])),
        lens("ids-alerts-pie", "Alertes par type", "ids-alerts", "lnsPie",
             {"g": col_terms("alert_type", "c", 5, "Type d'alerte"), "c": col_count("Alertes")},
             {"shape": "donut", "layers": [{
                 "layerId": "l1", "layerType": "data", "primaryGroups": ["g"], "metrics": ["c"],
                 "numberDisplay": "value", "categoryDisplay": "default", "legendDisplay": "default"}]}),
        lens("ids-alerts-time", "Alertes dans le temps", "ids-alerts", "lnsXY",
             # ordre imposé par Lens : les colonnes de regroupement avant la mesure
             {"t": col_date(), "g": col_terms("alert_type", "c", 5, "Type d'alerte"),
              "c": col_count("Alertes")},
             xy("bar_stacked", "t", ["c"], split="g")),
        lens("ids-top-ports", "Ports de destination les plus ciblés", "ids-ports", "lnsXY",
             {"p": col_terms("dst_port", "s", 10, "Port de destination", "number"),
              "s": col_metric("sum", "flows", "Connexions")},
             xy("bar_horizontal", "p", ["s"])),
    ]

    # ---- visualisations du modèle de Machine Learning
    objs += [
        lens("ids-ml-m-suspects", "Flux jugés suspects par le modèle", "ids-traffic", "lnsMetric",
             {"m": col_metric("sum", "suspect_flows", "Flux jugés suspects par le modèle")}, metric("m")),
        lens("ids-ml-m-truth", "Flux d'attaque réels (vérité terrain)", "ids-traffic", "lnsMetric",
             {"m": col_metric("sum", "attack_flows", "Flux d'attaque réels (vérité terrain)")}, metric("m")),
        lens("ids-ml-m-alerts", "Alertes du modèle ML", "ids-alerts", "lnsMetric",
             {"m": col_count("Alertes du modèle ML")}, metric("m"), query=ML_QUERY),
        lens("ids-ml-line", "Le modèle face à la réalité (par seconde)", "ids-traffic", "lnsXY",
             {"t": col_date(),
              "s": col_metric("average", "suspect_flows", "Flux suspects (modèle ML)"),
              "a": col_metric("average", "attack_flows", "Flux d'attaque réels (vérité terrain)")},
             # deux courbes seulement : plus elles se suivent, mieux le modèle voit l'attaque
             xy("line", "t", ["s", "a"])),
        lens("ids-ml-ports", "Ports qui reçoivent le plus de flux suspects", "ids-ports", "lnsXY",
             {"p": col_terms("dst_port", "s", 10, "Port de destination", "number"),
              "s": col_metric("sum", "suspect_flows", "Flux suspects")},
             xy("bar_horizontal", "p", ["s"]), query="suspect_flows > 0"),
    ]

    def saved_search(obj_id, title, query):
        return {
            "type": "search", "id": obj_id,
            "attributes": {
                "title": title,
                "columns": ["alert_type", "severity", "dst_port", "src_ip", "metric",
                            "metric_value", "threshold", "latency_s", "attack_labels"],
                "sort": [["window_start", "desc"]],
                "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
                    "query": {"query": query, "language": "kuery"}, "filter": [],
                    "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})},
            },
            "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                            "type": "index-pattern", "id": "ids-alerts"}],
        }

    objs.append(saved_search("ids-last-alerts", "Dernières alertes", ""))
    objs.append(saved_search("ids-ml-last-alerts", "Dernières alertes du modèle ML", ML_QUERY))

    # Disposition sur une grille de 48 colonnes
    layout = [  # (id, type, x, y, w, h)
        ("ids-m-flows", "lens", 0, 0, 16, 7),
        ("ids-m-alerts", "lens", 16, 0, 16, 7),
        ("ids-m-latency", "lens", 32, 0, 16, 7),
        ("ids-traffic-line", "lens", 0, 7, 48, 13),
        ("ids-alerts-pie", "lens", 0, 20, 16, 14),
        ("ids-alerts-time", "lens", 16, 20, 32, 14),
        ("ids-top-ports", "lens", 0, 34, 20, 15),
        ("ids-last-alerts", "search", 20, 34, 28, 15),
    ]
    ml_layout = [
        ("ids-ml-m-suspects", "lens", 0, 0, 16, 7),
        ("ids-ml-m-truth", "lens", 16, 0, 16, 7),
        ("ids-ml-m-alerts", "lens", 32, 0, 16, 7),
        ("ids-ml-line", "lens", 0, 7, 48, 14),
        ("ids-ml-ports", "lens", 0, 21, 18, 15),
        ("ids-alerts-time", "lens", 18, 21, 30, 15),
        ("ids-ml-last-alerts", "search", 0, 36, 48, 13),
    ]

    def dashboard(obj_id, title, description, layout):
        panels, refs = [], []
        for i, (oid, otype, x, y, w, h) in enumerate(layout):
            pid = f"p{i}"
            panels.append({"type": otype, "panelIndex": pid, "embeddableConfig": {},
                           "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                           "panelRefName": f"panel_{pid}"})
            refs.append({"name": f"{pid}:panel_{pid}", "type": otype, "id": oid})
        return {
            "type": "dashboard", "id": obj_id,
            "attributes": {
                "title": title, "description": description,
                "panelsJSON": json.dumps(panels),
                "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
                "timeRestore": True, "timeFrom": "now-15m", "timeTo": "now",
                "refreshInterval": {"pause": False, "value": 5000},
                "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []})},
            },
            "references": refs,
        }

    objs.append(dashboard(DASHBOARD_ID, "IDS - Supervision en temps réel",
                          "Trafic réseau et alertes de détection d'intrusions (Spark Structured Streaming)",
                          layout))
    objs.append(dashboard(ML_DASHBOARD_ID, "IDS - Modèle de Machine Learning",
                          "Flux jugés suspects par la forêt aléatoire, comparés à la vérité terrain, et alertes ML-Suspect",
                          ml_layout))
    return objs


def import_ndjson(path, kibana):
    boundary = uuid.uuid4().hex
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
            f"filename=\"dashboard.ndjson\"\r\nContent-Type: application/ndjson\r\n\r\n").encode()
    body += open(path, "rb").read() + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        f"{kibana}/api/saved_objects/_import?overwrite=true", data=body, method="POST",
        headers={"kbn-xsrf": "true", "Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req) as r:
        res = json.load(r)
    print(f"[kibana] import : succès={res.get('success')}, objets={res.get('successCount')}")
    for e in res.get("errors", []):
        print("   erreur :", e.get("id"), e.get("error"))
    return res.get("success")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kibana", default="http://localhost:5601")
    p.add_argument("--no-import", action="store_true")
    args = p.parse_args()
    import sys
    sys.stdout.reconfigure(encoding="utf-8")

    path = os.path.join(HERE, "dashboard.ndjson")
    with open(path, "w", encoding="utf-8") as f:
        for o in build_objects():
            f.write(json.dumps(o, ensure_ascii=False) + "\n")
    print(f"[kibana] {path} écrit")
    if not args.no_import and import_ndjson(path, args.kibana):
        print(f"[kibana] tableau de bord : {args.kibana}/app/dashboards#/view/{DASHBOARD_ID}")
        print(f"[kibana] modèle ML       : {args.kibana}/app/dashboards#/view/{ML_DASHBOARD_ID}")


if __name__ == "__main__":
    main()
