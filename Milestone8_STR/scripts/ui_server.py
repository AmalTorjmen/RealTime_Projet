#!/usr/bin/env python3
"""Interface web du milestone 8 : sert ui/index.html et l'etat des executions lu dans results/.

Usage :  python3 scripts/ui_server.py [--dir results] [--port 8080]
         puis ouvrir http://localhost:8080 et lancer un scenario dans un autre terminal (sudo make demo ...).

Le programme milestone8 ecrit, au fil de l'execution, pour chaque noeud X :
  <tag>_ui_X.jsonl      journal structure (evenements, risques, portes, bus, decisions)
  <tag>_chrono_X.tsv    chronologie texte
et a la fin : <tag>_tasks.csv, <tag>_events.csv, <tag>_decisions.csv (ou surcharge_levels.csv).
Le serveur relit ces fichiers a chaque requete : la page se met a jour pendant que le scenario tourne.
Bibliotheque standard uniquement ; ecoute sur 127.0.0.1.
"""
import argparse
import csv
import glob
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
INDEX = os.path.join(HERE, "..", "ui", "index.html")
NODES = "ABCD"


def read_lines(path):
    """Lignes completes seulement (le fichier peut etre en cours d'ecriture)."""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            data = f.read()
    except OSError:
        return []
    lines = data.split("\n")
    return lines[:-1]                     # la derniere est vide ou incomplete


def read_csv(path):
    try:
        with open(path, newline="", encoding="utf-8", errors="replace") as f:
            return list(csv.DictReader(f))
    except OSError:
        return []


def list_runs(d):
    runs = []
    for p in glob.glob(os.path.join(d, "*_ui_A.jsonl")):
        tag = os.path.basename(p)[: -len("_ui_A.jsonl")]
        runs.append({"tag": tag, "mtime": os.path.getmtime(p)})
    runs.sort(key=lambda r: -r["mtime"])
    return runs


def state(d, tag):
    ui = []
    for n in NODES:
        for line in read_lines(os.path.join(d, f"{tag}_ui_{n}.jsonl")):
            try:
                ui.append(json.loads(line))
            except ValueError:
                pass
    ui.sort(key=lambda r: r.get("t", 0))
    chrono = []
    for n in NODES:
        lines = read_lines(os.path.join(d, f"{tag}_chrono_{n}.tsv"))
        for line in lines[1:]:
            p = line.split("\t", 4)
            if len(p) == 5:
                try:
                    chrono.append({"t": int(p[0]), "te": int(p[1]), "n": p[2], "task": p[3], "txt": p[4]})
                except ValueError:
                    pass
    chrono.sort(key=lambda r: r["t"])
    ended = any(r.get("k") == "end" for r in ui)
    out = {"tag": tag, "ui": ui, "chrono": chrono[-1500:], "ended": ended}
    if ended:
        out["tasks"] = read_csv(os.path.join(d, f"{tag}_tasks.csv"))
        out["events"] = read_csv(os.path.join(d, f"{tag}_events.csv"))
        out["decisions"] = read_csv(os.path.join(d, f"{tag}_decisions.csv"))
    return out


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        if u.path in ("/", "/index.html"):
            with open(INDEX, "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if u.path == "/api/runs":
            return self._send(200, json.dumps(list_runs(self.server.dir)).encode(), "application/json")
        if u.path == "/api/state":
            tag = parse_qs(u.query).get("tag", [""])[0]
            if not tag or "/" in tag or "\\" in tag or ".." in tag:
                return self._send(400, b"{}", "application/json")
            return self._send(200, json.dumps(state(self.server.dir, tag)).encode(), "application/json")
        self._send(404, b"introuvable", "text/plain")

    def log_message(self, *a):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="results")
    ap.add_argument("--port", type=int, default=8080)
    a = ap.parse_args()
    os.makedirs(a.dir, exist_ok=True)
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), Handler)
    srv.dir = os.path.abspath(a.dir)
    print(f"Interface : http://localhost:{a.port}   (donnees : {srv.dir})")
    print("Lancez un scenario dans un autre terminal, par exemple :  sudo make demo   ou   sudo make interactif")
    print("Ctrl+C pour arreter.")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
