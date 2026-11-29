#!/usr/bin/env python3
"""Figures du milestone 6 a partir des CSV produits par ./milestone6.

Usage :  ./milestone6 all        (cree demo_fifo.csv, demo_ia.csv, results_load.csv)
         python3 plot_milestone6.py [--csv DIR] [--out DIR]
Prerequis : pip install matplotlib
"""
import argparse
import csv
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

D_MS = 100                                    # deadline de la decision complete d'un vol
STEP_COLOR = {"recherche porte": "#d95f02", "calcul chemin": "#1b9e77", "notification": "#7570b3"}
CLASS_NAME = {2: "Critique (>= 70 %)", 1: "A surveiller (50-70 %)", 0: "Faible (< 50 %)"}
CLASS_COLOR = {2: "#c0392b", 1: "#e69f00", 0: "#2e86c1"}


def read_csv(path):
    if not os.path.exists(path):
        sys.exit(f"Fichier introuvable : {path}\nLancez d'abord  make run   (ou make rt)")
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def fig_gantt(csv_dir, out):
    fig, axes = plt.subplots(2, 1, figsize=(9, 5.2), sharex=True)
    for ax, (fname, title) in zip(axes, [("demo_fifo.csv", "FIFO (référence)"),
                                         ("demo_ia.csv", "Priorité IA")]):
        rows = read_csv(os.path.join(csv_dir, fname))
        risk = {r["vol"]: float(r["risque"]) for r in rows}
        flights = sorted(risk, key=lambda v: -risk[v])            # le plus risqué en haut
        done = {}
        for r in rows:
            y = flights.index(r["vol"])
            s, e = float(r["start_ms"]), float(r["end_ms"])
            ax.barh(y, e - s, left=s, color=STEP_COLOR[r["etape"]], edgecolor="white", height=0.55)
            done[r["vol"]] = max(done.get(r["vol"], 0), e)
        for v, t in done.items():
            ax.text(t + 0.12, flights.index(v), f"{t:.1f} ms", va="center", fontsize=8)
        ax.set_yticks(range(len(flights)))
        ax.set_yticklabels([f"{v} ({100 * risk[v]:.0f} %)" for v in flights])
        ax.invert_yaxis()
        ax.set_title(title, fontsize=10, loc="left")
        ax.grid(axis="x", alpha=0.3)
        ax.set_xlim(0, 11)
    axes[1].set_xlabel("temps depuis l’arrivée de la rafale (ms)")
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in STEP_COLOR.values()]
    axes[0].legend(handles, STEP_COLOR.keys(), loc="lower right", fontsize=8, ncol=3)
    fig.suptitle("Trois vols simultanés : exécution de T4, FIFO contre priorité IA", fontsize=11)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig6_1_gantt_demo.png"), dpi=160)
    plt.close(fig)


def load_table(csv_dir):
    t = {}
    for r in read_csv(os.path.join(csv_dir, "results_load.csv")):
        key = (int(r["N"]), r["politique"], int(r["classe"]))
        t[key] = {"n": int(r["nb_vols"]), "mean": float(r["R_moy_ms"]),
                  "max": float(r["R_max_ms"]), "miss": int(r["deadlines_manquees"])}
    return t


def fig_critical(t, out):
    ns = sorted({k[0] for k in t})
    fig, ax = plt.subplots(figsize=(7.5, 4.6))
    for pol, color, mk in [("FIFO", "#7f8c8d", "o"), ("IA", "#c0392b", "s")]:
        ax.plot(ns, [t[(n, pol, 2)]["mean"] for n in ns], marker=mk, color=color, label=f"{pol} : moyenne")
        ax.plot(ns, [t[(n, pol, 2)]["max"] for n in ns], marker=mk, color=color, ls="--", alpha=0.6,
                label=f"{pol} : maximum")
    ax.axhline(D_MS, color="black", lw=1.2, ls=":")
    ax.text(ns[0], D_MS + 3, f"deadline D = {D_MS} ms", fontsize=8)
    ax.set_ylim(0, 140)                          # place libre au-dessus de D pour la légende
    ax.set_xlabel("nombre de vols simultanés N")
    ax.set_ylabel("temps de réponse des vols critiques (ms)")
    ax.set_title("Vols critiques (risque ≥ 70 %) : temps de réponse en fonction de la charge", fontsize=10)
    ax.set_xticks(ns)
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8, loc="upper left", ncol=2)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig6_2_temps_reponse_critiques.png"), dpi=160)
    plt.close(fig)


def fig_by_class(t, out, n=24):
    fig, ax = plt.subplots(figsize=(7, 4.4))
    width = 0.36
    for i, (pol, hatch) in enumerate([("FIFO", ""), ("IA", "//")]):
        xs = [j + (i - 0.5) * width for j in range(3)]
        vals = [t[(n, pol, c)]["mean"] for c in (2, 1, 0)]
        ax.bar(xs, vals, width, label=pol, hatch=hatch, edgecolor="black",
               color=[CLASS_COLOR[c] for c in (2, 1, 0)])
        for x, v in zip(xs, vals):
            ax.text(x, v + 1, f"{v:.0f}", ha="center", fontsize=8)
    ax.set_xticks(range(3))
    ax.set_xticklabels([CLASS_NAME[c] for c in (2, 1, 0)], fontsize=8)
    ax.set_ylabel("temps de réponse moyen (ms)")
    ax.set_title(f"N = {n} vols : l'IA réordonne, elle ne supprime pas le travail", fontsize=10)
    ax.legend(title="politique (hachuré = IA)", fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig6_3_reponse_par_classe.png"), dpi=160)
    plt.close(fig)


def fig_miss(t, out, n=48):
    fig, ax = plt.subplots(figsize=(7, 4.4))
    width = 0.36
    for i, (pol, hatch) in enumerate([("FIFO", ""), ("IA", "//")]):
        xs = [j + (i - 0.5) * width for j in range(3)]
        vals = [t[(n, pol, c)]["miss"] for c in (2, 1, 0)]
        ax.bar(xs, vals, width, label=pol, hatch=hatch, edgecolor="black",
               color=[CLASS_COLOR[c] for c in (2, 1, 0)])
        for x, v in zip(xs, vals):
            ax.text(x, v + 1, str(v), ha="center", fontsize=8)
    ax.set_xticks(range(3))
    ax.set_xticklabels([CLASS_NAME[c] for c in (2, 1, 0)], fontsize=8)
    ax.set_ylabel(f"deadlines manquées (sur {t[(n, 'FIFO', 2)]['n']} vols par classe)")
    ax.set_title(f"Surcharge (N = {n}, 120 ms de travail pour D = {D_MS} ms) : qui rate sa deadline ?", fontsize=10)
    ax.legend(title="politique (hachuré = IA)", fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig6_4_deadlines_surcharge.png"), dpi=160)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default=".")
    ap.add_argument("--out", default="figs")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    fig_gantt(a.csv, a.out)
    t = load_table(a.csv)
    fig_critical(t, a.out)
    fig_by_class(t, a.out)
    fig_miss(t, a.out)
    print(f"4 figures ecrites dans {a.out}/")


if __name__ == "__main__":
    main()
