"""Milestone 2 - DEPLOIEMENT : export de la régression logistique vers le C.

Produit dans deployment/c/ :
  - model_lr.txt      : paramètres du modèle (moyenne/écart-type du scaler, poids, biais),
                        lus UNE FOIS au démarrage par risk_model_load()
  - test_vectors.csv  : jeu de test en valeurs BRUTES + probabilité de référence sklearn,
                        pour vérifier que le C donne les mêmes résultats

Usage : python deployment/export_model.py   (après training/train.py)
"""
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
OUT = HERE / "c"
OUT.mkdir(exist_ok=True)

scaler = joblib.load(ROOT / "preprocessing" / "artifacts" / "scaler.pkl")
model = joblib.load(ROOT / "training" / "models" / "logistic_regression.pkl")

test = pd.read_csv(ROOT / "data" / "processed" / "test_preprocessed.csv")
features = [c for c in test.columns if c != "missed"]

assert list(scaler.feature_names_in_) == features, "ordre des variables incohérent"
assert hasattr(model, "coef_"), "le modèle doit être une LogisticRegression simple (sans Pipeline)"

w = model.coef_.ravel()
b = float(model.intercept_[0])


def line(name, values):
    return name + " " + " ".join(repr(float(v)) for v in values)


with open(OUT / "model_lr.txt", "w") as f:
    f.write("RISK_MODEL_V1\n")
    f.write(f"n_features {len(features)}\n")
    f.write("features " + " ".join(features) + "\n")
    f.write(line("mean", scaler.mean_) + "\n")
    f.write(line("scale", scaler.scale_) + "\n")
    f.write(line("weights", w) + "\n")
    f.write(f"bias {b!r}\n")

# Valeurs brutes (avant normalisation) + proba sklearn de référence
X_scaled = test[features]
X_raw = scaler.inverse_transform(X_scaled)
proba = model.predict_proba(X_scaled)[:, 1]
out = pd.DataFrame(X_raw, columns=features)
out["proba_sklearn"] = proba
out.to_csv(OUT / "test_vectors.csv", index=False, float_format="%.12g")

print("Features :", features)
print("Poids    :", dict(zip(features, np.round(w, 4))))
print("Biais    :", round(b, 4))
print("Exporté  :", OUT / "model_lr.txt", "et", OUT / "test_vectors.csv")
