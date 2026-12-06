#!/usr/bin/env python3
"""Analyse et figures du milestone 7 a partir des CSV produits par ./milestone7.

Usage :  make run                       (cree results/demo_*.csv et results/load_*.csv)
         python3 plot_milestone7.py [--csv DIR] [--out DIR]
Affiche les tableaux de latence par saut et ecrit hop_latency.csv dans DIR.
Prerequis : python3-matplotlib
"""
import argparse
import csv
import os
import statistics
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

NODES = "ABCD"
NODE_NAME = {"A": "A  vols / portes", "B": "B  IA", "C": "C  ordonnancement", "D": "D  passagers"}
BLUE, ORANGE, AQUA, GRAY = "#257de0", "#f47230", "#00b894", "#666666"
RED = "#d63031"
FLIGHT_COLOR = {"TU701": ORANGE, "TU703": BLUE, "TU702": AQUA}
INK, INK2 = "#191919", "#666666"

plt.rcParams.update({"font.size": 9, "axes.edgecolor": "#bbbbbb", "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False})


def read_csv(path, required=True):
    if not os.path.exists(path):
        if required:
            sys.exit(f"Fichier introuvable : {path}\nLancez d'abord  make run")
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def read_msgs(csv_dir, tag):
    rows = []
    for n in NODES:
        rows += read_csv(os.path.join(csv_dir, f"{tag}_msgs_{n}.csv"))
    return [r for r in rows if r["type"] not in ("HELLO", "PING", "PONG", "SHUTDOWN", "READY")]


def pctl(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * (len(v) - 1) + 0.5))] if v else 0.0


# ---------------------------------------------------------------- figure 1 : diagramme de sequence de la demo
def fig_sequence(csv_dir, out):
    rows = [r for r in read_msgs(csv_dir, "demo") if r["run"] == "0" and r["type"] != "STATE_REQ"
            and r["type"] != "STATE_REP"]
    if not rows:
        return
    t0 = min(int(r["t_send_ns"]) for r in rows)
    names = {}  # nom du vol par (flight) : retrouve via l'ordre des profils (0=TU702, 1=TU703, 2=TU701)
    prof = {"0": "TU702", "1": "TU703", "2": "TU701"}
    xs = {n: i for i, n in enumerate(NODES)}
    fig, ax = plt.subplots(figsize=(8.6, 7.2))
    for n in NODES:
        ax.axvline(xs[n], color="#dddddd", lw=1.2, zorder=0)
    rows.sort(key=lambda r: int(r["t_send_ns"]))
    tmax = max((int(r["t_recv_ns"]) - t0) / 1e6 for r in rows)
    step = 0.03 * tmax
    placed = []
    for r in rows:
        ts = (int(r["t_send_ns"]) - t0) / 1e6
        tr = (int(r["t_recv_ns"]) - t0) / 1e6
        fl = prof.get(r["flight"], "") if r["type"] != "GATE_DOWN" else ""
        col = FLIGHT_COLOR.get(fl, GRAY)
        x0, x1 = xs[r["src"]], xs[r["dst"]]
        ax.annotate("", xy=(x1, tr), xytext=(x0, ts),
                    arrowprops=dict(arrowstyle="-|>", color=col, lw=1.6, shrinkA=0, shrinkB=0))
        label = f"{r['type']} {fl}".strip()
        xm = (x0 + x1) / 2
        y = (ts + tr) / 2
        while any(abs(px - xm) < 0.6 and abs(py - y) < step for px, py in placed):
            y += step                                   # evite que deux etiquettes se recouvrent
        placed.append((xm, y))
        ax.text(xm, y, label, fontsize=7, color=INK, ha="center", va="bottom",
                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85))
    ax.set_xticks(range(4))
    ax.set_xticklabels([NODE_NAME[n] for n in NODES])
    ax.xaxis.tick_top()
    ax.set_ylim(tmax + 3 * step, -step)
    ax.set_ylabel("temps depuis le premier message (ms)")
    ax.set_xlim(-0.4, 3.4)
    ax.spines["bottom"].set_visible(False)
    handles = [plt.Line2D([], [], color=c, lw=2) for c in (ORANGE, BLUE, AQUA, GRAY)]
    ax.legend(handles, ["TU701 (87 %, critique)", "TU703 (63 %, à surveiller)", "TU702 (22 %, faible)", "G12 indisponible"],
              loc="upper center", bbox_to_anchor=(0.5, -0.01), ncol=4, fontsize=8, frameon=False)
    ax.set_title("Scénario TU701 : messages échangés entre les 4 nœuds", loc="left", fontsize=11, pad=28)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig7_1_sequence_demo.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- figure 2 : RTT
def fig_rtt(csv_dir, out):
    rows = read_csv(os.path.join(csv_dir, "demo_rtt.csv"), required=False)
    if not rows:
        return
    data = {n: [float(r["rtt_us"]) for r in rows if r["peer"] == n] for n in "BCD"}
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    kw = dict(whis=(1, 99), showfliers=False, patch_artist=True, medianprops=dict(color=INK, lw=1.5), widths=0.5)
    try:                                      # matplotlib >= 3.10
        bp = ax.boxplot([data[n] for n in "BCD"], orientation="horizontal", **kw)
    except TypeError:                         # matplotlib < 3.10 (Ubuntu 22.04 / 24.04)
        bp = ax.boxplot([data[n] for n in "BCD"], vert=False, **kw)
    for b in bp["boxes"]:
        b.set(facecolor="#d6e6f9", edgecolor=BLUE)
    for n_i, n in enumerate("BCD", start=1):
        ax.text(pctl(data[n], 0.99) + 2, n_i, f"médiane {statistics.median(data[n]):.0f} µs · p99 {pctl(data[n], .99):.0f} µs",
                va="center", fontsize=8, color=INK2)
    ax.set_yticklabels([f"A ↔ {NODE_NAME[n]}" for n in "BCD"])
    ax.set_xlabel("aller-retour PING/PONG (µs), moustaches p1–p99")
    ax.grid(axis="x", alpha=0.3)
    ax.set_title(f"Aller-retour A ↔ nœud : {len(data['B'])} mesures, message de 168 octets", loc="left", fontsize=10)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig7_2_rtt.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- latence par saut en fonction de N
def hop_table(csv_dir, out_csv):
    rows = read_msgs(csv_dir, "load")
    by_n = {}
    for r in rows:
        by_n.setdefault(int(r["n_burst"]), []).append(r)
    table = []
    print("\n=== Latence de communication par saut (t_recv - t_send) et attente en file (t_pop - t_recv) ===")
    print("     N | messages | comm moy | comm p95 | comm max | file moy | file p95 | file max   (µs)")
    for n in sorted(by_n):
        c = [float(r["comm_us"]) for r in by_n[n]]
        q = [float(r["file_us"]) for r in by_n[n]]
        row = dict(N=n, messages=len(c), comm_moy=statistics.mean(c), comm_p95=pctl(c, .95), comm_max=max(c),
                   file_moy=statistics.mean(q), file_p95=pctl(q, .95), file_max=max(q))
        table.append(row)
        print(f"{n:6d} | {len(c):8d} | {row['comm_moy']:8.1f} | {row['comm_p95']:8.1f} | {row['comm_max']:8.1f} | "
              f"{row['file_moy']:8.1f} | {row['file_p95']:8.1f} | {row['file_max']:8.1f}")
    links = {}
    for r in rows:
        links.setdefault(f"{r['src']}→{r['dst']} {r['type']}", []).append(float(r["comm_us"]))
    print("\n  Par lien (toutes rafales) :")
    for k in sorted(links):
        print(f"    {k:22s} n={len(links[k]):5d}  moy {statistics.mean(links[k]):7.1f} µs  p95 {pctl(links[k], .95):7.1f} µs")
    with open(out_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(table[0].keys()))
        w.writeheader()
        for row in table:
            w.writerow({k: (round(v, 3) if isinstance(v, float) else v) for k, v in row.items()})
    return table


def fig_hops(table, out):
    ns = [t["N"] for t in table]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for ax, key, title in [(axes[0], "comm", "Communication (t_recv − t_send)"),
                           (axes[1], "file", "Attente dans la file du nœud (t_pop − t_recv)")]:
        ax.plot(ns, [t[key + "_moy"] for t in table], "-o", color=BLUE, lw=2, ms=6, label="moyenne")
        ax.plot(ns, [t[key + "_p95"] for t in table], "-s", color=ORANGE, lw=2, ms=6, label="p95")
        ax.set_xscale("log")
        if key == "file":
            ax.set_yscale("log")
        else:
            ax.set_ylim(0, None)
        ax.set_xlabel("vols émis simultanément (N)")
        ax.set_ylabel("µs par message")
        ax.set_title(title, loc="left", fontsize=10)
        ax.grid(alpha=0.3, which="both")
        ax.legend(frameon=False, fontsize=8)
    fig.suptitle("Effet du nombre de messages sur un saut entre nœuds", fontsize=11, x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig7_3_latence_saut_vs_N.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- figure 4 : bout en bout par classe + deadline
DEADLINE_MS = 100.0   # deadline de T4 (decision), milestones 3 et 6


def fig_e2e(csv_dir, out):
    rows = read_csv(os.path.join(csv_dir, "load_summary.csv"))
    ns = [int(r["N"]) for r in rows]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    ax = axes[0]
    for key, col, mk, lab in [("crit_moy_ms", RED, "o", "critique (≥ 70 %)"),
                              ("surv_moy_ms", ORANGE, "s", "à surveiller (50–70 %)"),
                              ("faible_moy_ms", GRAY, "^", "faible (< 50 %)")]:
        pts = [(int(r["N"]), float(r[key])) for r in rows if float(r[key]) > 0]
        ax.plot([p[0] for p in pts], [p[1] for p in pts], "-" + mk, color=col, lw=2, ms=6, label=lab)
    ax.axhline(DEADLINE_MS, color="black", lw=1, ls="--")
    ax.text(ns[0], DEADLINE_MS * 1.12, f"deadline {DEADLINE_MS:.0f} ms", fontsize=8)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("vols émis simultanément (N)")
    ax.set_ylabel("événement → décision, moyenne (ms)")
    ax.set_title("Temps moyen par classe de risque", loc="left", fontsize=10)
    ax.grid(alpha=0.3, which="both")
    ax.legend(frameon=False, fontsize=8)

    ax = axes[1]
    width = 0.27
    x = list(range(len(ns)))
    for j, (cls, col, lab) in enumerate([("crit", RED, "critique"), ("surv", ORANGE, "à surveiller"), ("faible", GRAY, "faible")]):
        pct = [100.0 * int(r["miss_" + cls]) / int(r["vols_" + cls]) if int(r["vols_" + cls]) else 0 for r in rows]
        ax.bar([i + (j - 1) * width for i in x], pct, width, color=col, label=lab)
    ax.set_xticks(x)
    ax.set_xticklabels([str(n) for n in ns])
    ax.set_ylim(0, 100)
    ax.set_xlabel("vols émis simultanément (N)")
    ax.set_ylabel("décisions après la deadline (%)")
    ax.set_title(f"Deadlines manquées ({DEADLINE_MS:.0f} ms)", loc="left", fontsize=10)
    ax.grid(alpha=0.3, axis="y")
    ax.legend(frameon=False, fontsize=8)
    fig.suptitle("Temps de bout en bout mesuré par le nœud A (C et D servent les messages par risque IA)",
                 fontsize=11, x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig7_4_bout_en_bout_deadline.png"), dpi=160)
    plt.close(fig)


# ---------------------------------------------------------------- figure 5 : natif contre Docker
def _docker_paths(ddir, dtag):
    """CSV Docker : un dossier par noeud (docker/results/A ... D), prefixe <dtag>_demo / <dtag>_load."""
    rtt = os.path.join(ddir, "A", f"{dtag}_demo_rtt.csv")
    summ = os.path.join(ddir, "A", f"{dtag}_load_summary.csv")
    msgs = {n: os.path.join(ddir, n, f"{dtag}_load_msgs_{n}.csv") for n in NODES}
    return rtt, summ, msgs


def _hops_by_n(rows):
    by_n = {}
    for r in rows:
        if r["type"] in ("HELLO", "PING", "PONG", "SHUTDOWN", "READY"):
            continue
        by_n.setdefault(int(r["n_burst"]), []).append(float(r["comm_us"]))
    return {n: statistics.mean(v) for n, v in sorted(by_n.items())}


def fig_native_docker(csv_dir, nort_dir, ddir, dtag, out):
    rtt_d, summ_d, msgs_d = _docker_paths(ddir, dtag)
    missing = [p for p in [rtt_d, summ_d] + list(msgs_d.values()) if not os.path.exists(p)]
    if missing:
        print(f"\nFigure 5 (natif / Docker) non produite : CSV Docker absents (ex. {missing[0]}).")
        print("Lancez les deux scenarios Docker (voir README, partie 2), puis  make figs")
        return
    rtt_n = read_csv(os.path.join(csv_dir, "demo_rtt.csv"))
    rtt_dk = read_csv(rtt_d)
    summ_n = read_csv(os.path.join(csv_dir, "load_summary.csv"))
    summ_dk = read_csv(summ_d)
    hop_n = _hops_by_n(sum((read_csv(os.path.join(csv_dir, f"load_msgs_{n}.csv")) for n in NODES), []))
    hop_dk = _hops_by_n(sum((read_csv(msgs_d[n]) for n in NODES), []))
    # reference native SANS SCHED_FIFO (make nort) : separe l'effet de Docker de celui des priorites temps reel
    has_nort = all(os.path.exists(os.path.join(nort_dir, f)) for f in
                   ["demo_rtt.csv", "load_summary.csv"] + [f"load_msgs_{n}.csv" for n in NODES])
    if has_nort:
        rtt_nr = read_csv(os.path.join(nort_dir, "demo_rtt.csv"))
        e_nr = {int(r["N"]): float(r["e2e_moy_ms"]) for r in read_csv(os.path.join(nort_dir, "load_summary.csv"))}
        hop_nr = _hops_by_n(sum((read_csv(os.path.join(nort_dir, f"load_msgs_{n}.csv")) for n in NODES), []))
    else:
        print(f"\n(Pas de reference native sans SCHED_FIFO dans {nort_dir}/ : lancez  make nort  pour l'ajouter a la figure 5.)")

    def med(rows, n):
        v = [float(r["rtt_us"]) for r in rows if r["peer"] == n]
        return statistics.median(v), pctl(v, .99)

    e_n = {int(r["N"]): float(r["e2e_moy_ms"]) for r in summ_n}
    e_d = {int(r["N"]): float(r["e2e_moy_ms"]) for r in summ_dk}
    series = [("natif, SCHED_FIFO (results/)", BLUE, "o", rtt_n, hop_n, e_n)]
    if has_nort:
        series.append(("natif, sans SCHED_FIFO", GRAY, "^", rtt_nr, hop_nr, e_nr))
    series.append(("Docker (bridge)", ORANGE, "s", rtt_dk, hop_dk, e_d))

    print("\n=== Natif contre Docker (aller-retour : mediane / p99 en µs ; saut : moyenne en µs ; bout en bout : moyenne en ms) ===")
    for lab, _, _, rt, hp, ee in series:
        print(f"  {lab}")
        print("    RTT  " + "   ".join(f"A<->{n} {med(rt, n)[0]:6.1f} / {med(rt, n)[1]:6.1f}" for n in "BCD"))
        print("    N      " + "".join(f"{n:>9d}" for n in sorted(ee)))
        print("    saut   " + "".join(f"{hp.get(n, 0):9.1f}" for n in sorted(ee)))
        print("    e2e    " + "".join(f"{ee[n]:9.2f}" for n in sorted(ee)))

    fig, axes = plt.subplots(1, 3, figsize=(14, 4))
    ax = axes[0]
    x = list(range(3))
    w = 0.8 / len(series)
    for j, (lab, col, _, rows, _, _) in enumerate(series):
        m = [med(rows, n) for n in "BCD"]
        ax.bar([i + (j - (len(series) - 1) / 2) * w for i in x], [v[0] for v in m], w, color=col, label=lab,
               yerr=[[0] * 3, [v[1] - v[0] for v in m]], capsize=3, error_kw=dict(ecolor=INK2, lw=1))
    ax.set_xticks(x)
    ax.set_xticklabels([f"A ↔ {n}" for n in "BCD"])
    ax.set_ylabel("aller-retour (µs) : médiane, trait = p99")
    ax.set_title("Aller-retour PING/PONG", loc="left", fontsize=10)
    ax.grid(alpha=0.3, axis="y")

    for ax, idx, ylab, title, logy in [
            (axes[1], 4, "µs par message (moyenne)", "Communication d'un saut (t_recv − t_send)", True),
            (axes[2], 5, "événement → décision, moyenne (ms)", "Bout en bout mesuré par A", True)]:
        for ser in series:
            lab, col, mk, data = ser[0], ser[1], ser[2], ser[idx]
            ns = sorted(data)
            ax.plot(ns, [data[n] for n in ns], "-" + mk, color=col, lw=2, ms=6, label=lab)
        ax.set_xscale("log")
        if logy:
            ax.set_yscale("log")
        else:
            ax.set_ylim(0, None)
        ax.set_xlabel("vols émis simultanément (N)")
        ax.set_ylabel(ylab)
        ax.set_title(title, loc="left", fontsize=10)
        ax.grid(alpha=0.3, which="both")
    handles = [plt.Line2D([], [], color=col, marker=mk, lw=2, ms=6) for _, col, mk, *_ in series]
    fig.legend(handles, [ser[0] for ser in series], loc="lower center", ncol=len(series), frameon=False, fontsize=9)
    fig.suptitle("Exécution native contre 4 conteneurs Docker (même machine, même code)", fontsize=11, x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    fig.savefig(os.path.join(out, "fig7_5_natif_docker.png"), dpi=160)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="results")
    ap.add_argument("--out", default="figs")
    ap.add_argument("--nort", default="results_nort", help="mesures natives sans SCHED_FIFO (make nort)")
    ap.add_argument("--docker", default="docker/results", help="dossier des CSV Docker (un sous-dossier par noeud)")
    ap.add_argument("--docker-tag", default="docker", help="prefixe des CSV Docker (docker_demo_*, docker_load_*)")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    fig_sequence(a.csv, a.out)
    fig_rtt(a.csv, a.out)
    table = hop_table(a.csv, os.path.join(a.csv, "hop_latency.csv"))
    fig_hops(table, a.out)
    fig_e2e(a.csv, a.out)
    fig_native_docker(a.csv, a.nort, a.docker, a.docker_tag, a.out)
    print(f"\nFigures écrites dans {a.out}/")


if __name__ == "__main__":
    main()
