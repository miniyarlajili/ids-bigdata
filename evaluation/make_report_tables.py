"""
Génère les tableaux LaTeX du chapitre 5 à partir des résultats mesurés
(reports/evaluation.json, performance.json, tolerance_pannes.json).

Les chiffres du rapport ne sont donc jamais recopiés à la main : après une nouvelle
évaluation, relancer ce script puis recompiler le rapport.

Usage :
  python evaluation/evaluate.py --runs reports/runs.json
  python evaluation/make_report_tables.py
Résultat : rapport/chapitres/resultats_generes.tex
"""

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPORTS = os.path.join(ROOT, "reports")


def load(name):
    with open(os.path.join(REPORTS, name), encoding="utf-8") as f:
        return json.load(f)


def num(v, dec=0):
    """12345.6 -> '12~346' (espace insécable comme séparateur de milliers, virgule décimale)."""
    if v is None:
        return "--"
    s = f"{v:,.{dec}f}".replace(",", "~").replace(".", ",")
    return s


def pct(v):
    return "--" if v is None else f"{v * 100:.1f}".replace(".", ",") + "~\\%"


def tex(s):
    return str(s).replace("_", "\\_").replace("&", "\\&").replace("%", "\\%")


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ev, perf, fault = load("evaluation.json"), load("performance.json"), load("tolerance_pannes.json")
    g, f, lat = ev["global"], ev["global"]["fenetres"], ev["latence_alertes"]
    runs = ev["par_rejeu"]
    out = ["% Fichier généré par evaluation/make_report_tables.py -- ne pas modifier à la main.", ""]

    def macro(name, value):
        out.append(f"\\newcommand{{\\{name}}}{{{value}}}")

    macro("resNbRejeux", len(runs))
    macro("resFluxRejoues", num(sum(r.get("flows_sent") or 0 for r in runs)))
    macro("resFenetres", num(f["total"]))
    macro("resVP", num(f["vrais_positifs"]))
    macro("resFP", num(f["faux_positifs"]))
    macro("resFN", num(f["faux_negatifs"]))
    macro("resVN", num(f["vrais_negatifs"]))
    macro("resDetection", pct(f["taux_detection"]))
    macro("resPrecision", pct(f["precision"]))
    macro("resFun", "--" if f["f1"] is None else f"{f['f1']:.3f}".replace(".", ","))
    macro("resFausses", pct(f["taux_fausses_alertes"]))
    macro("resAlertes", num(lat["alertes"]))
    macro("resLatMoy", num(lat["moyenne_s"], 2))
    macro("resLatMed", num(lat["mediane_s"], 2))
    macro("resLatP", num(lat["p95_s"], 2))
    macro("resLatMax", num(lat["max_s"], 2))
    macro("resRTO", num(fault["temps_de_reprise_rto_s"], 1))
    macro("resPanneEnvoyes", num(fault["flux_envoyes"]))
    macro("resPanneComptes", num(fault["flux_comptes_final"]))

    # ---- détection par type d'attaque (les fenêtres glissent : chaque flux est dans deux fenêtres)
    out += ["", "\\newcommand{\\tableauParAttaque}{%"]
    for r in g["par_attaque"]:
        out.append(f"{tex(r['attaque'])} & {num(r['fenetres_attaquees'])} & {num(r['fenetres_detectees'])} & "
                   f"{pct(r['taux_detection_fenetres'])} & {pct(r['taux_detection_flux'])} & {tex(r['regles'])} \\\\")
    out.append("}")

    out += ["", "\\newcommand{\\tableauParRegle}{%"]
    for r in g["par_regle"]:
        out.append(f"{tex(r['regle'])} & {num(r['alertes'])} & {num(r['justes'])} & {num(r['fausses'])} & "
                   f"{pct(r['precision'])} \\\\")
    out.append("}")

    out += ["", "\\newcommand{\\tableauParRejeu}{%"]
    for r in runs:
        w = r["fenetres"]
        labels = ", ".join(a["attaque"] for a in r["par_attaque"]) or "aucune"
        out.append(f"{tex(r['name'])} & {num(r.get('flows_sent'))} & {num(w['vrais_positifs'])} & "
                   f"{num(w['faux_positifs'])} & {num(w['faux_negatifs'])} & {num(w['vrais_negatifs'])} & "
                   f"{pct(w['taux_detection'])} \\\\")
    out.append("}")

    out += ["", "\\newcommand{\\tableauPerformance}{%"]
    for p in perf:
        out.append(f"{tex(p['label'])} & {num(p['flux_envoyes'])} & {num(p['flux_comptes'])} & "
                   f"{num(p['debit_median_flux_s'])} & {num(p['latence_mediane_s'], 2)} & "
                   f"{num(p['latence_p95_s'], 2)} & {num(p['latence_max_s'], 2)} \\\\")
    out.append("}")

    path = os.path.join(ROOT, "rapport", "chapitres", "resultats_generes.tex")
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(out) + "\n")
    print(f"[rapport] {path} écrit ({len(runs)} rejeux, {len(g['par_attaque'])} types d'attaque)")


if __name__ == "__main__":
    main()
