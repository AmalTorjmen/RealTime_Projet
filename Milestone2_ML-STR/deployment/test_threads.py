"""Test multi-threads (Python) du modèle .pkl entraîné : régression logistique + scaler.

Usage (depuis ML-STR/) : python deployment/test_threads.py [n_threads]
Vérifie que : (1) le .pkl charge, (2) les threads donnent les mêmes résultats que
le calcul séquentiel et que la référence sklearn de test_vectors.csv, (3) le cas TU701.
"""
import sys
import threading
import time
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
N_THREADS = int(sys.argv[1]) if len(sys.argv) > 1 else 8

# --- Chargement UNE FOIS (lecture seule ensuite) ---
scaler = joblib.load(ROOT / "preprocessing" / "artifacts" / "scaler.pkl")
model = joblib.load(ROOT / "training" / "models" / "logistic_regression.pkl")
FEATURES = list(scaler.feature_names_in_)
print(f"Modèle chargé : {type(model).__name__}, variables = {FEATURES}")


def risk(x_raw: pd.DataFrame) -> np.ndarray:
    """x_raw : valeurs BRUTES -> probabilité de correspondance manquée."""
    xs = pd.DataFrame(scaler.transform(x_raw), columns=FEATURES, index=x_raw.index)
    return model.predict_proba(xs)[:, 1]


# --- Données : valeurs brutes + référence sklearn ---
vec = pd.read_csv(ROOT / "deployment" / "c" / "test_vectors.csv")
X = vec[FEATURES]
seq = risk(X)  # référence séquentielle

# --- Test multi-threads : chaque thread traite sa part, ligne par ligne (1 appel = 1 cas) ---
results = np.zeros(len(X))
errors = []


def worker(idx):
    try:
        for i in idx:
            results[i] = risk(X.iloc[[i]])[0]
    except Exception as e:  # noqa: BLE001
        errors.append(e)


chunks = np.array_split(np.arange(len(X)), N_THREADS)
threads = [threading.Thread(target=worker, args=(c,)) for c in chunks]
t0 = time.perf_counter()
for t in threads:
    t.start()
for t in threads:
    t.join()
dt = time.perf_counter() - t0

diff = np.abs(results - seq)
print(f"\n[Threads] {N_THREADS} threads, {len(X)} cas, {dt:.2f} s ({dt / len(X) * 1e6:.0f} µs/appel)")
print(f"  erreurs de thread        : {len(errors)}")
print(f"  écart max threads/séquentiel : {diff.max():.3e}")
print(f"  écart max vs proba_sklearn (CSV) : {np.abs(results - vec['proba_sklearn']).max():.3e}")
print(f"  décisions différentes (0,5)  : {int(((results >= .5) != (vec['proba_sklearn'] >= .5)).sum())}")
ok = not errors and diff.max() < 1e-12

# --- Scénario TU701 appelé depuis plusieurs threads en même temps ---
tu701 = pd.DataFrame([dict(delay=20, n_connecting=35, time_remaining=35, gate_distance=450,
                           security_queue=120, security_rate=10, buses_available=1,
                           gate_changed=1, estimated_transfer=7.0)])[FEATURES]
out = []
ths = [threading.Thread(target=lambda: out.append(risk(tu701)[0])) for _ in range(N_THREADS)]
[t.start() for t in ths]
[t.join() for t in ths]
r = out[0]
print(f"\n[TU701] risque = {100 * r:.2f} % -> "
      f"{'CRITIQUE (priorité maximale)' if r >= .7 else 'A SURVEILLER' if r >= .5 else 'normal'}"
      f"   (identique dans les {N_THREADS} threads : {len(set(out)) == 1})")
ok = ok and len(set(out)) == 1
print("\n=>", "OK" if ok else "ECHEC")
sys.exit(0 if ok else 1)
