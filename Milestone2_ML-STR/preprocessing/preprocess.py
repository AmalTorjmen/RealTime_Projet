"""Milestone 2 - PREPROCESSING
Charge le dataset brut, sépare train/test (80/20 stratifié), normalise les
variables (StandardScaler ajusté sur le train uniquement) et sauvegarde :
  - data/processed/train_preprocessed.csv
  - data/processed/test_preprocessed.csv
  - preprocessing/artifacts/scaler.pkl  (nécessaire pour l'inférence temps réel)

Usage : python preprocessing/preprocess.py
"""
from pathlib import Path

import joblib
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw" / "dataset_connections.csv"
PROCESSED = ROOT / "data" / "processed"
ARTIFACTS = Path(__file__).resolve().parent / "artifacts"
PROCESSED.mkdir(parents=True, exist_ok=True)
ARTIFACTS.mkdir(parents=True, exist_ok=True)

# 1. Load dataset
df = pd.read_csv(RAW)

# 2. Separate features and target
X = df.drop(columns=["missed"])
y = df["missed"]

# 3. Check data
print("Missing values:", X.isnull().sum().sum())
print("Dataset shape:", X.shape)

# 4. Split data (80% Train / 20% Test)
X_train, X_test, y_train, y_test = train_test_split(
    X, y,
    test_size=0.20,
    random_state=42,
    stratify=y,
)

# 5. Normalize numerical features (fit on train only -> no data leakage)
scaler = StandardScaler()
X_train_scaled = scaler.fit_transform(X_train)
X_test_scaled = scaler.transform(X_test)

# 6. Convert back to DataFrames
X_train = pd.DataFrame(X_train_scaled, columns=X.columns, index=X_train.index)
X_test = pd.DataFrame(X_test_scaled, columns=X.columns, index=X_test.index)

# 7. Save preprocessed datasets + scaler
X_train.assign(missed=y_train).to_csv(PROCESSED / "train_preprocessed.csv", index=False)
X_test.assign(missed=y_test).to_csv(PROCESSED / "test_preprocessed.csv", index=False)
joblib.dump(scaler, ARTIFACTS / "scaler.pkl")

print("\nPreprocessing completed!")
print("Training set:", X_train.shape)
print("Testing set:", X_test.shape)

print("\nTraining target distribution:")
print(y_train.value_counts(normalize=True))

print("\nTesting target distribution:")
print(y_test.value_counts(normalize=True))
print("\nScaler saved in", ARTIFACTS / "scaler.pkl")
