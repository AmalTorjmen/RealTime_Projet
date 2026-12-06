#!/usr/bin/env python3
"""Figures du milestone 8 a partir des CSV produits par ./milestone8 (make scenarios).

Usage :  python3 plot_milestone8.py [--csv results] [--out figs]
Prerequis : python3-matplotlib

  fig8_1_chronogramme_enonce.png    execution reelle des taches apres chaque evenement du scenario de l'enonce
  fig8_2_temps_reponse.png          temps de reponse maximal de chaque tache compare a sa deadline
  fig8_3_surcharge.png              surcharge : effet de l'IA dans la file de C, temps de reaction, deadlines manquees
  fig8_4_reaction_evenements.png    temps de reaction de chaque evenement compare au budget de sa chaine
"""
import argparse
import csv
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BLUE, ORANGE, AQUA, GRAY, RED = "#257de0", "#f47230", "#00b894", "#666666", "#d63031"
INK, INK2 = "#191919", "#666666"
NODE_COLOR = {"A": BLUE, "B": AQUA, "C": ORANGE, "D": "#8e6bd6"}
TASK_ORDER = [("A", "T_gate"), ("A", "T1"), ("A", "T4a"), ("A", "T4b"), ("B", "T3"), ("C", "T4"), ("D", "T_pax"), ("D", "T2")]
DEADLINE = {"T_gate": 50, "T1": 100, "T4": 100, "T4a": 100, "T4b": 100, "T_pax": 100, "T3": 200, "T2": 500}

plt.rcParams.update({"font.size": 9, "axes.edgecolor": "#bbbbbb", "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False})


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def jobs(csv_dir, tag):
    rows = []
    for n in "ABCD":
        rows += read_csv(os.path.join(csv_dir, f"{tag}_jobs_{n}.csv"))
    return rows


# ---------------------------------------------------------------- figure 1 : chronogramme du scenario de l'enonce
def fig_chronogramme(csv_dir, out):
    ev = read_csv(os.path.join(csv_dir, "enonce_events.csv"))
    jb = jobs(csv_dir, "enonce")
    if not ev or not jb:
        print("figure 1 : enonce_events.csv ou enonce_jobs_*.csv absent (make demo)")
        return
    fig, axes = plt.subplots(1, len(ev), figsize=(4.6 * len(ev), 4.2), squeeze=False)
    rows = {k: i for i, k in enumerate(TASK_ORDER)}
    for ax, e in zip(axes[0], ev):
        t0 = int(e["t_event_ns"])
        last = float(e["derniere_decision_ms"])
        hi = (last if last > 0 else 20) * 1.08 + 1
        lo = -0.03 * hi
        for j in jb:
            key = (j["noeud"], j["tache"])
            if key not in rows:
                continue
            a, s, en = (int(j[k]) - t0 for k in ("act_ns", "start_ns", "end_ns"))
            if en / 1e6 < lo or s / 1e6 > hi:
                continue
            y = rows[key]
            ax.barh(y, (en - s) / 1e6, left=s / 1e6, height=0.6, color=NODE_COLOR[key[0]], edgecolor="none")
            if a < s and (s - a) / 1e6 > 0.2:                      # attente avant execution
                ax.plot([a / 1e6, s / 1e6], [y, y], color=INK2, lw=0.8, ls=":")
        ax.axvline(0, color=INK, lw=1)
        t1 = [int(j["start_ns"]) - t0 for j in jb if j["tache"] == "T3" and 0 <= (int(j["start_ns"]) - t0) / 1e6 <= hi]
        if t1 and min(t1) / 1e6 > 0.5 * hi:                    # la chaine n'a demarre qu'au reveil periodique suivant
            ax.annotate("", xy=(min(t1) / 1e6, len(TASK_ORDER) - 1.6), xytext=(0, len(TASK_ORDER) - 1.6),
                        arrowprops=dict(arrowstyle="<->", color=INK2, lw=0.8))
            per = "T1, periode 100 ms" if e["evenement"].startswith("retard") else "T2, periode 500 ms"
            ax.text(min(t1) / 2e6, len(TASK_ORDER) - 1.75, f"attente du prochain reveil de la tache\nperiodique qui detecte l'evenement ({per})",
                    ha="center", va="bottom", fontsize=8, color=INK2)
        if last > 0:
            ax.axvline(last, color=RED, lw=1.2, ls="--")
            ax.text(last, len(TASK_ORDER) - 0.4, f" decision\n {last:.1f} ms", color=RED, fontsize=8, va="top")
        ax.set_xlim(lo, hi)
        ax.set_ylim(-0.7, len(TASK_ORDER) - 0.3)
        ax.set_yticks(range(len(TASK_ORDER)))
        ax.set_yticklabels([f"{n}  {t}" for n, t in TASK_ORDER])
        ax.invert_yaxis()
        ax.set_xlabel("temps reel depuis l'evenement (ms)")
        ax.set_title(f"{e['heure_simulee'][:5]}  {e['evenement']}", loc="left", fontsize=10)
        ax.grid(alpha=0.3, axis="x")
    handles = [plt.Rectangle((0, 0), 1, 1, color=NODE_COLOR[n]) for n in "ABCD"]
    fig.legend(handles, ["A vols et ressources", "B IA", "C decision", "D passagers"], loc="lower center", ncol=4,
               frameon=False, fontsize=9)
    fig.suptitle("Scenario de l'enonce : execution reelle des taches apres chaque evenement (pointilles = attente avant execution)",
                 fontsize=11, x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    fig.savefig(os.path.join(out, "fig8_1_chronogramme_enonce.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- figure 2 : temps de reponse contre deadlines
def fig_temps_reponse(csv_dir, out):
    series = []
    for tag, lab, col in [("enonce", "enonce", BLUE), ("simultane", "simultane", AQUA)]:
        rows = read_csv(os.path.join(csv_dir, f"{tag}_tasks.csv"))
        if rows:
            series.append((lab, col, {r["tache"]: float(r["R_max_ms"]) for r in rows if int(r["jobs"]) > 0}))
    sur = read_csv(os.path.join(csv_dir, "surcharge_tasks.csv"))
    if sur:
        nmax = max(int(r["N"]) for r in sur)
        series.append((f"surcharge N = {nmax}", ORANGE, {r["tache"]: float(r["R_max_ms"]) for r in sur if int(r["N"]) == nmax}))
    if not series:
        print("figure 2 : *_tasks.csv absents")
        return
    tasks = ["T_gate", "T1", "T4", "T4a", "T4b", "T_pax", "T3", "T2"]
    fig, ax = plt.subplots(figsize=(10, 4))
    w = 0.8 / len(series)
    for k, (lab, col, d) in enumerate(series):
        xs = [i + (k - (len(series) - 1) / 2) * w for i in range(len(tasks))]
        ax.bar(xs, [d.get(t, 0) for t in tasks], w, color=col, label=lab)
    for i, t in enumerate(tasks):
        ax.plot([i - 0.45, i + 0.45], [DEADLINE[t]] * 2, color=RED, lw=1.5)
    ax.plot([], [], color=RED, lw=1.5, label="deadline D")
    ax.set_xticks(range(len(tasks)))
    ax.set_xticklabels(tasks)
    ax.set_yscale("log")
    ax.set_ylabel("temps de reponse maximal R max (ms)")
    ax.set_title("Temps de reponse maximal de chaque tache (R = fin - activation) compare a sa deadline", loc="left", fontsize=10)
    ax.grid(alpha=0.3, axis="y", which="both")
    ax.legend(frameon=False, fontsize=8, ncol=4, loc="upper left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig8_2_temps_reponse.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- figure 3 : surcharge
def fig_surcharge(csv_dir, out):
    lv = read_csv(os.path.join(csv_dir, "surcharge_levels.csv"))
    tk = read_csv(os.path.join(csv_dir, "surcharge_tasks.csv"))
    if not lv:
        print("figure 3 : surcharge_levels.csv absent (make surcharge)")
        return
    ns = [int(r["N"]) for r in lv]
    fig, axes = plt.subplots(1, 3, figsize=(14, 4))
    ax = axes[0]
    for key, col, mk, lab in [("attente_C_crit_ms", RED, "o", "critique"), ("attente_C_surv_ms", ORANGE, "s", "a surveiller"),
                              ("attente_C_faible_ms", GRAY, "^", "faible")]:
        ax.plot(ns, [float(r[key]) for r in lv], "-" + mk, color=col, lw=2, ms=6, label=lab)
    ax.set_xscale("log")
    ax.set_xlabel("vols perturbes simultanement (N)")
    ax.set_ylabel("attente moyenne dans la file de C (ms)")
    ax.set_title("Effet de l'IA : attente des demandes de risque dans C", loc="left", fontsize=10)
    ax.grid(alpha=0.3, which="both")
    ax.legend(frameon=False, fontsize=8)

    ax = axes[1]
    for key, col, mk, lab in [("crit_moy_ms", RED, "o", "critique (moy.)"), ("surv_moy_ms", ORANGE, "s", "a surveiller (moy.)"),
                              ("faible_moy_ms", GRAY, "^", "faible (moy.)")]:
        ax.plot(ns, [float(r[key]) for r in lv], "-" + mk, color=col, lw=2, ms=6, label=lab)
    ax.plot(ns, [float(r["max_ms"]) for r in lv], "--", color=INK, lw=1, label="maximum")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("vols perturbes simultanement (N)")
    ax.set_ylabel("evenement -> decision (ms)")
    ax.set_title("Temps de reaction (chaine complete)", loc="left", fontsize=10)
    ax.grid(alpha=0.3, which="both")
    ax.legend(frameon=False, fontsize=8)

    ax = axes[2]
    tasks = ["T_gate", "T1", "T4", "T4a", "T4b", "T_pax", "T3", "T2"]
    colors = {"T_gate": RED, "T1": BLUE, "T4": ORANGE, "T4a": "#9ec5f0", "T4b": "#5b9be0", "T_pax": "#8e6bd6", "T3": AQUA, "T2": GRAY}
    bottom = [0] * len(ns)
    for t in tasks:
        pct = []
        for n in ns:
            r = [x for x in tk if int(x["N"]) == n and x["tache"] == t]
            pct.append(100 * int(r[0]["deadlines_manquees"]) / max(1, int(r[0]["jobs"])) if r else 0)
        if any(pct):
            ax.bar(range(len(ns)), pct, 0.6, bottom=bottom, color=colors[t], label=t)
            bottom = [b + p for b, p in zip(bottom, pct)]
    ax.set_xticks(range(len(ns)))
    ax.set_xticklabels([str(n) for n in ns])
    ax.set_xlabel("vols perturbes simultanement (N)")
    ax.set_ylabel("jobs hors deadline (% des jobs de la tache)")
    ax.set_title("Deadlines manquees par tache", loc="left", fontsize=10)
    ax.grid(alpha=0.3, axis="y")
    if any(bottom):
        ax.legend(frameon=False, fontsize=8)
    else:
        ax.text(0.5, 0.5, "aucune deadline manquee", transform=ax.transAxes, ha="center", color=INK2)
    fig.suptitle("Scenario de surcharge : N vols retardes et N/10 portes en panne au meme instant (N double a chaque palier)",
                 fontsize=11, x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig8_3_surcharge.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- figure 4 : reaction par evenement
def fig_reaction(csv_dir, out):
    items = []
    for tag in ["retard", "porte", "enonce", "simultane"]:
        for r in read_csv(os.path.join(csv_dir, f"{tag}_events.csv")):
            if int(r["decisions"]) > 0:
                items.append((f"{tag} : {r['evenement']}", float(r["derniere_decision_ms"]), float(r["budget_ms"])))
    if not items:
        print("figure 4 : *_events.csv absents")
        return
    fig, ax = plt.subplots(figsize=(10, 0.42 * len(items) + 1.4))
    ys = list(range(len(items)))
    ax.barh(ys, [i[1] for i in items], 0.55, color=BLUE, label="temps de reaction mesure")
    ax.scatter([i[2] for i in items], ys, marker="|", s=250, color=RED, label="budget de la chaine (somme des deadlines)", zorder=3)
    for y, (_, v, b) in zip(ys, items):
        ax.text(v * 1.15, y, f"{v:.1f} ms", va="center", fontsize=8, color=INK2)
    ax.set_yticks(ys)
    ax.set_yticklabels([i[0] for i in items])
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlabel("evenement -> decision recue par A (ms, echelle log)")
    ax.set_title("Temps de reaction de chaque evenement compare au budget de sa chaine", loc="left", fontsize=10)
    ax.grid(alpha=0.3, axis="x", which="both")
    ax.set_xlim(right=max(max(i[2] for i in items), max(i[1] for i in items)) * 3)
    h, l = ax.get_legend_handles_labels()
    fig.legend(h, l, frameon=False, fontsize=8, loc="lower center", ncol=2)
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    fig.savefig(os.path.join(out, "fig8_4_reaction_evenements.png"), dpi=160)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="results")
    ap.add_argument("--out", default="figs")
    a = ap.parse_args()
    if not os.path.isdir(a.csv):
        sys.exit(f"dossier {a.csv} introuvable : lancez d'abord  make scenarios")
    os.makedirs(a.out, exist_ok=True)
    fig_chronogramme(a.csv, a.out)
    fig_temps_reponse(a.csv, a.out)
    fig_surcharge(a.csv, a.out)
    fig_reaction(a.csv, a.out)
    print(f"Figures ecrites dans {a.out}/")


if __name__ == "__main__":
    main()
