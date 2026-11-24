"""Milestone 2 - TESTING / EVALUATION
Évalue sur le jeu de test les modèles sauvegardés par training/train.py :
métriques globales, matrices de confusion, courbes ROC/AUC, seuils de décision
et latence d'inférence unitaire (pertinente pour le temps réel).

Sorties :
  - testing/results/final_test_comparison.csv
  - testing/results/confusion_roc_summary.csv
  - testing/figures/*.png

Usage : python testing/test.py   (après training/train.py)
"""
import time
from pathlib import Path

import joblib
import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from sklearn.metrics import (ConfusionMatrixDisplay, accuracy_score, confusion_matrix,
                             f1_score, precision_score, recall_score, roc_auc_score,
                             roc_curve)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
FIG_DIR = HERE / "figures"
RESULTS_DIR = HERE / "results"
MODELS_DIR = ROOT / "training" / "models"
FIG_DIR.mkdir(exist_ok=True)
RESULTS_DIR.mkdir(exist_ok=True)

# ==========================================
# 1. LOAD TEST DATASET + TRAINED MODELS
# ==========================================

test = pd.read_csv(ROOT / "data" / "processed" / "test_preprocessed.csv")
X, y = test.drop(columns=["missed"]), test["missed"]

names = {"Logistic Regression": "logistic_regression",
         "Random Forest": "random_forest",
         "Gradient Boosting": "gradient_boosting"}
models = {n: joblib.load(MODELS_DIR / f"{f}.pkl") for n, f in names.items()}

THRESHOLDS = (0.5, 0.7)   # 0.7 = seuil de risque critique du Milestone 1

# ==========================================
# 2. PREDICTIONS, METRICS, LATENCY
# ==========================================

probas, final_rows, threshold_rows = {}, [], []

for n, m in models.items():
    # Prédiction sur tout le jeu de test (temps total)
    start = time.perf_counter()
    y_pred = m.predict(X)
    batch_time = time.perf_counter() - start
    p = m.predict_proba(X)[:, 1]
    probas[n] = p

    final_rows.append({
        "Model": n,
        "Accuracy": accuracy_score(y, y_pred),
        "Precision": precision_score(y, y_pred, zero_division=0),
        "Recall": recall_score(y, y_pred, zero_division=0),
        "F1-score": f1_score(y, y_pred, zero_division=0),
        "ROC-AUC": roc_auc_score(y, p),
        "Prediction Time (s)": batch_time,
    })

    # Latence d'une prédiction unique (cas réel : un vol à la fois)
    x1 = X.iloc[[0]]
    for _ in range(50):
        m.predict_proba(x1)  # warm-up
    t = []
    for _ in range(300):
        s = time.perf_counter()
        m.predict_proba(x1)
        t.append(time.perf_counter() - s)
    t = np.array(t) * 1000

    for th in THRESHOLDS:
        yp = (p >= th).astype(int)
        tn, fp, fn, tp = confusion_matrix(y, yp).ravel()
        threshold_rows.append({
            "Model": n, "Threshold": th, "TN": tn, "FP": fp, "FN": fn, "TP": tp,
            "Precision": precision_score(y, yp, zero_division=0),
            "Recall": recall_score(y, yp), "F1": f1_score(y, yp),
            "ROC-AUC": roc_auc_score(y, p),
            "Latency_single_median_ms": np.median(t),
            "Latency_single_p99_ms": np.percentile(t, 99),
        })

final_df = pd.DataFrame(final_rows)
summary_df = pd.DataFrame(threshold_rows).round(4)
final_df.to_csv(RESULTS_DIR / "final_test_comparison.csv", index=False)
summary_df.to_csv(RESULTS_DIR / "confusion_roc_summary.csv", index=False)

# ==========================================
# 3. CONFUSION MATRICES (threshold = 0.5)
# ==========================================

labels = ["Réussie", "Manquée"]

fig, axes = plt.subplots(1, 3, figsize=(15, 4.5))
for ax, (n, p) in zip(axes, probas.items()):
    ConfusionMatrixDisplay.from_predictions(
        y, (p >= 0.5).astype(int), display_labels=labels,
        cmap="Blues", ax=ax, colorbar=False, values_format="d")
    ax.set_title(f"{n}\n(seuil = 0,5)")
    ax.set_xlabel("Classe prédite")
    ax.set_ylabel("Classe réelle")
plt.tight_layout()
plt.savefig(FIG_DIR / "confusion_matrices_all.png", dpi=200)
plt.close()

for n, p in probas.items():
    fig, ax = plt.subplots(figsize=(4.5, 4))
    ConfusionMatrixDisplay.from_predictions(
        y, (p >= 0.5).astype(int), display_labels=labels,
        cmap="Blues", ax=ax, colorbar=False, values_format="d")
    ax.set_title(f"Matrice de confusion - {n}")
    plt.tight_layout()
    plt.savefig(FIG_DIR / f"confusion_{names[n]}.png", dpi=200)
    plt.close()

# ==========================================
# 4. ROC CURVES
# ==========================================

colors = {"Logistic Regression": "#1f77b4", "Random Forest": "#2ca02c",
          "Gradient Boosting": "#d62728"}

fig, ax = plt.subplots(figsize=(6, 5.5))
for n, p in probas.items():
    fpr, tpr, _ = roc_curve(y, p)
    auc = roc_auc_score(y, p)
    ax.plot(fpr, tpr, lw=2, color=colors[n], label=f"{n} (AUC = {auc:.4f})")

    f2, a2 = plt.subplots(figsize=(5.5, 5))
    a2.plot(fpr, tpr, lw=2, color=colors[n], label=f"AUC = {auc:.4f}")
    a2.plot([0, 1], [0, 1], "k--", lw=1, label="Aléatoire (AUC = 0,5)")
    a2.set(xlabel="Taux de faux positifs", ylabel="Taux de vrais positifs",
           title=f"Courbe ROC - {n}")
    a2.legend(loc="lower right")
    a2.grid(alpha=.3)
    f2.tight_layout()
    f2.savefig(FIG_DIR / f"roc_{names[n]}.png", dpi=200)
    plt.close(f2)

ax.plot([0, 1], [0, 1], "k--", lw=1, label="Aléatoire (AUC = 0,5)")
ax.set(xlabel="Taux de faux positifs", ylabel="Taux de vrais positifs",
       title="Comparaison des courbes ROC (jeu de test)")
ax.legend(loc="lower right")
ax.grid(alpha=.3)
plt.tight_layout()
plt.savefig(FIG_DIR / "roc_comparison.png", dpi=200)
plt.close()

print("========== FINAL TEST COMPARISON ==========")
print(final_df.round(4).to_string(index=False))
print("\n========== THRESHOLDS / LATENCY ==========")
print(summary_df.to_string(index=False))
