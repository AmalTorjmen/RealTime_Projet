"""Milestone 2 - TRAINING
Entraînement uniquement : validation croisée stratifiée sur le jeu d'entraînement,
puis entraînement final de chaque modèle sur tout le train et sauvegarde.
Le jeu de test n'est PAS utilisé ici (voir testing/test.py).

Sorties :
  - training/models/*.pkl
  - training/results/stratified_kfold_comparison.csv
  - training/results/training_times.csv

Usage : python training/train.py   (après preprocessing/preprocess.py)
"""
import time
from pathlib import Path

import joblib
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold, cross_validate

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
MODELS_DIR = HERE / "models"
RESULTS_DIR = HERE / "results"
MODELS_DIR.mkdir(exist_ok=True)
RESULTS_DIR.mkdir(exist_ok=True)

# ==========================================
# 1. LOAD TRAINING DATASET
# ==========================================

train_df = pd.read_csv(ROOT / "data" / "processed" / "train_preprocessed.csv")

X_train = train_df.drop(columns=["missed"])
y_train = train_df["missed"]

print("Dataset loaded successfully")
print("Training samples:", len(X_train))
print("Number of features:", X_train.shape[1])

# ==========================================
# 2. DEFINE MODELS
# ==========================================

models = {
    # Les données sont déjà normalisées par preprocessing/preprocess.py :
    # pas de second StandardScaler (modèle plus simple à exporter en C).
    "Logistic Regression": LogisticRegression(max_iter=1000),

    "Random Forest": RandomForestClassifier(
        n_estimators=100,
        random_state=42,
    ),

    "Gradient Boosting": GradientBoostingClassifier(
        random_state=42,
    ),
}

# ==========================================
# 3. STRATIFIED K-FOLD
# ==========================================

skf = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)

scoring = ["accuracy", "precision", "recall", "f1", "roc_auc"]

cv_results = []

# ==========================================
# 4. CROSS VALIDATION (on training data only)
# ==========================================

for name, model in models.items():

    print("\n================================")
    print("Cross-validation:", name)
    print("================================")

    start = time.time()

    scores = cross_validate(
        model,
        X_train,
        y_train,
        cv=skf,
        scoring=scoring,
        n_jobs=-1,
    )

    elapsed = time.time() - start

    results = {
        "Model": name,
        "Accuracy": scores["test_accuracy"].mean(),
        "Accuracy Std": scores["test_accuracy"].std(),
        "Precision": scores["test_precision"].mean(),
        "Recall": scores["test_recall"].mean(),
        "F1-score": scores["test_f1"].mean(),
        "ROC-AUC": scores["test_roc_auc"].mean(),
        "Training Time (s)": elapsed,
    }

    cv_results.append(results)

    print("Accuracy :", round(results["Accuracy"], 4))
    print("Precision:", round(results["Precision"], 4))
    print("Recall   :", round(results["Recall"], 4))
    print("F1-score :", round(results["F1-score"], 4))
    print("ROC-AUC  :", round(results["ROC-AUC"], 4))
    print("Time     :", round(elapsed, 4), "seconds")

# ==========================================
# 5. CROSS-VALIDATION COMPARISON
# ==========================================

comparison = pd.DataFrame(cv_results)

print("\n========== STRATIFIED K-FOLD COMPARISON ==========")
print(comparison.to_string(index=False))

comparison.to_csv(RESULTS_DIR / "stratified_kfold_comparison.csv", index=False)

# ==========================================
# 6. FINAL TRAINING (full training set) + SAVE
# ==========================================

fit_times = []

for name, model in models.items():

    print("\nFinal training:", name)

    start = time.time()
    model.fit(X_train, y_train)
    train_time = time.time() - start

    fit_times.append({"Model": name, "Training Time (s)": train_time})

    joblib.dump(model, MODELS_DIR / f"{name.lower().replace(' ', '_')}.pkl")
    print("Training time:", round(train_time, 4), "seconds")

pd.DataFrame(fit_times).to_csv(RESULTS_DIR / "training_times.csv", index=False)

print("\nModels saved in", MODELS_DIR)
print("Cross-validation saved in", RESULTS_DIR / "stratified_kfold_comparison.csv")
print("Training times saved in", RESULTS_DIR / "training_times.csv")
