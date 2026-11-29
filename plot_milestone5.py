#!/usr/bin/env python3
"""
AI SMART AIRPORT - Milestone 5 : visualisations des resultats du simulateur.

Etapes :
    make && mkdir -p csv figs
    ./milestone5 --csv csv                    # phase 1, phase 2 (N=10,15,16) + balayage
    ./milestone5 sweep --dset nominal --csv csv   # balayage avec D = T (comparaison)
    python3 plot_milestone5.py --csv csv --out figs

Figures produites (PNG, 200 dpi) :
    fig_gantt_phase1.png           diagrammes de Gantt RM / DM / EDF, scenario nominal
    fig_gantt_phase2_N<N>.png      diagrammes de Gantt RM / DM / EDF, N vols (stress)
    fig_misses_vs_N.png            deadlines manquees en fonction de N (+ charge U)
    fig_response_ratio_N<N>.png    Rmax / D par tache et par politique
    fig_nominal_vs_stress.png      balayage D = T versus D < T
"""
import argparse
import csv
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.lines import Line2D

POLICIES = ["RM", "DM", "EDF"]
TASKS = ["T_gate", "T1", "T4", "T3", "T2"]            # ordre d'affichage (haut -> bas)
COLORS = {"T_gate": "#d95f02", "T1": "#1b9e77", "T4": "#7570b3",
          "T3": "#e7298a", "T2": "#66a61e"}
POL_COLORS = {"RM": "#1f77b4", "DM": "#ff7f0e", "EDF": "#2ca02c"}
LATE = "#d62728"


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def have(path):
    if not os.path.exists(path):
        print(f"  (fichier absent, figure ignoree : {path})", file=sys.stderr)
        return False
    return True


# ---------------------------------------------------------------------------
def draw_gantt(ax, csv_dir, tag, policy, window):
    seg = read_csv(os.path.join(csv_dir, f"gantt_{tag}_{policy}.csv"))
    jobs = read_csv(os.path.join(csv_dir, f"jobs_{tag}_{policy}.csv"))
    row = {t: i for i, t in enumerate(TASKS)}
    for s in seg:
        a, b = float(s["start_ms"]), float(s["end_ms"])
        if a >= window:
            continue
        ax.broken_barh([(a, min(b, window) - a)], (len(TASKS) - 1 - row[s["task"]] - 0.35, 0.7),
                       facecolors=COLORS[s["task"]], edgecolor="none")
    n_late = 0
    for j in jobs:
        r, d, f, late = float(j["release_ms"]), float(j["deadline_ms"]), float(j["finish_ms"]), int(j["late"])
        y = len(TASKS) - 1 - row[j["task"]]
        if r < window:
            ax.plot([r], [y + 0.5], marker="^", color="black", ms=3.5, lw=0)          # activation
        if d <= window:
            ax.plot([d], [y + 0.5], marker="v", color=LATE if late else "black", ms=5, lw=0)  # deadline
        if late and r < window:
            n_late += 1
            ax.plot([d, min(f, window)], [y, y], color=LATE, lw=3, solid_capstyle="butt")
            ax.plot([d], [y], marker="x", color=LATE, ms=8, mew=2)
    ax.set_xlim(0, window)
    ax.set_ylim(-0.6, len(TASKS) - 0.2)
    ax.set_yticks(range(len(TASKS)))
    ax.set_yticklabels(list(reversed(TASKS)))
    ax.grid(axis="x", alpha=0.3)
    ax.set_title(f"{policy}" + (f" : {n_late} job(s) en retard" if n_late else " : aucune deadline manquee"),
                 loc="left", fontsize=10, color=LATE if n_late else "black")


def gantt_figure(csv_dir, out, tag, title, window):
    if not all(have(os.path.join(csv_dir, f"gantt_{tag}_{p}.csv")) for p in POLICIES):
        return
    fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True)
    for ax, p in zip(axes, POLICIES):
        draw_gantt(ax, csv_dir, tag, p, window)
    axes[-1].set_xlabel("temps (ms)")
    handles = [Patch(color=COLORS[t], label=t) for t in TASKS]
    handles += [Line2D([], [], marker="^", color="black", lw=0, label="activation"),
                Line2D([], [], marker="v", color="black", lw=0, label="deadline"),
                Line2D([], [], marker="x", color=LATE, lw=0, mew=2, label="deadline manquee"),
                Line2D([], [], color=LATE, lw=3, label="retard")]
    fig.legend(handles=handles, loc="lower center", ncol=9, fontsize=8, frameon=False)
    fig.suptitle(title, fontsize=12)
    fig.tight_layout(rect=(0, 0.04, 1, 0.97))
    fig.savefig(out, dpi=200)
    plt.close(fig)
    print("  ->", out)


# ---------------------------------------------------------------------------
def misses_figure(csv_dir, out):
    path = os.path.join(csv_dir, "sweep_stress.csv")
    if not have(path):
        return
    rows = read_csv(path)
    N = [int(r["N"]) for r in rows]
    U = [float(r["U"]) for r in rows]
    fig, ax = plt.subplots(figsize=(10, 5))
    for p, mk in zip(POLICIES, ["o", "s", "^"]):
        y = [int(r[p]) for r in rows]
        ax.plot(N, y, marker=mk, ms=5, lw=1.8, color=POL_COLORS[p], label=p)
        first = next((n for n, v in zip(N, y) if v > 0), None)
        if first:
            ax.axvline(first, color=POL_COLORS[p], ls=":", alpha=0.6)
            ax.annotate(f"{p} : 1er echec\nN={first}", (first, max(y) * 0.92 - 4 * POLICIES.index(p)),
                        fontsize=8, color=POL_COLORS[p], ha="right")
    ax.set_xlabel("nombre de vols simultanes N")
    ax.set_ylabel("deadlines manquees (5 s simulees)")
    ax.grid(alpha=0.3)
    ax2 = ax.twinx()
    ax2.plot(N, [u * 100 for u in U], color="gray", ls="--", lw=1, label="charge U")
    ax2.set_ylabel("charge processeur U (%)", color="gray")
    ax2.set_ylim(0, 100)
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, loc="upper left")
    ax.set_title("Effet de l'augmentation de charge (deadlines contraintes D < T)")
    fig.tight_layout()
    fig.savefig(out, dpi=200)
    plt.close(fig)
    print("  ->", out)


def ratio_figure(csv_dir, out, tag, N):
    if not all(have(os.path.join(csv_dir, f"summary_{tag}_{p}.csv")) for p in POLICIES):
        return
    data = {p: {r["task"]: r for r in read_csv(os.path.join(csv_dir, f"summary_{tag}_{p}.csv"))} for p in POLICIES}
    fig, ax = plt.subplots(figsize=(10, 4.8))
    w = 0.26
    for k, p in enumerate(POLICIES):
        vals = [float(data[p][t]["rmax_ms"]) / float(data[p][t]["d_ms"]) for t in TASKS]
        xs = [i + (k - 1) * w for i in range(len(TASKS))]
        bars = ax.bar(xs, vals, w, color=POL_COLORS[p], label=p)
        for b, v in zip(bars, vals):
            if v > 1:
                b.set_edgecolor(LATE)
                b.set_linewidth(2)
    ax.axhline(1.0, color=LATE, ls="--", lw=1.2)
    ax.text(len(TASKS) - 0.5, 1.02, "deadline", color=LATE, ha="right", fontsize=8)
    ax.set_xticks(range(len(TASKS)))
    ax.set_xticklabels(TASKS)
    ax.set_ylabel("temps de reponse max / deadline")
    ax.set_title(f"N = {N} vols : marge sur les deadlines (contour rouge = deadline depassee)")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out, dpi=200)
    plt.close(fig)
    print("  ->", out)


def nominal_vs_stress(csv_dir, out):
    a, b = os.path.join(csv_dir, "sweep_nominal.csv"), os.path.join(csv_dir, "sweep_stress.csv")
    if not (have(a) and have(b)):
        return
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6), sharey=False)
    for ax, path, title in zip(axes, [a, b], ["Deadlines nominales (D = T)", "Deadlines contraintes (D < T)"]):
        rows = read_csv(path)
        N = [int(r["N"]) for r in rows]
        for p, mk in zip(POLICIES, ["o", "s", "^"]):
            ax.plot(N, [int(r[p]) for r in rows], marker=mk, ms=4, lw=1.5, color=POL_COLORS[p], label=p)
        ax.set_title(title)
        ax.set_xlabel("N vols simultanes")
        ax.set_ylabel("deadlines manquees")
        ax.grid(alpha=0.3)
        ax.legend()
    fig.suptitle("RM = DM = EDF tant que D = T ; les politiques se separent des que D < T")
    fig.tight_layout()
    fig.savefig(out, dpi=200)
    plt.close(fig)
    print("  ->", out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="csv")
    ap.add_argument("--out", default="figs")
    ap.add_argument("--stress-n", type=int, nargs="*", default=[15, 16])
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    print("Generation des figures :")
    gantt_figure(args.csv, os.path.join(args.out, "fig_gantt_phase1.png"), "phase1",
                 "Phase 1 - scenario nominal (1 vol, D = T) : RM, DM et EDF identiques", 100)
    for n in args.stress_n:
        gantt_figure(args.csv, os.path.join(args.out, f"fig_gantt_phase2_N{n}.png"), f"phase2_N{n}",
                     f"Phase 2 - stress, N = {n} vols simultanes (D < T)", 100)
        ratio_figure(args.csv, os.path.join(args.out, f"fig_response_ratio_N{n}.png"), f"phase2_N{n}", n)
    misses_figure(args.csv, os.path.join(args.out, "fig_misses_vs_N.png"))
    nominal_vs_stress(args.csv, os.path.join(args.out, "fig_nominal_vs_stress.png"))


if __name__ == "__main__":
    main()
