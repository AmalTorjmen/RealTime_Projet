"""Milestone 2 - EDA (analyse exploratoire du dataset brut). Usage : python preprocessing/eda.py"""
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

# 1. Load dataset
ROOT = Path(__file__).resolve().parents[1]
df = pd.read_csv(ROOT / "data" / "raw" / "dataset_connections.csv")

# 2. General information
print("Dataset shape:", df.shape)
print("\nMissing values:\n", df.isnull().sum())
print("\nDuplicates:", df.duplicated().sum())
print("\nStatistical description:\n", df.describe())

# 3. Target distribution
plt.figure(figsize=(6, 4))
sns.countplot(data=df, x="missed")
plt.title("Distribution of Missed Connections")
plt.xlabel("Missed (0 = No, 1 = Yes)")
plt.ylabel("Number of passengers")
plt.tight_layout()
plt.show()

# 4. Correlation matrix
plt.figure(figsize=(8, 6))
sns.heatmap(
    df.corr(),
    annot=True,
    cmap="coolwarm",
    fmt=".2f"
)
plt.title("Correlation Matrix")
plt.tight_layout()
plt.show()

# 5. Important feature distributions
fig, axes = plt.subplots(1, 2, figsize=(11, 4))

sns.histplot(df["delay"], bins=25, kde=True, ax=axes[0])
axes[0].set_title("Flight Delay Distribution")

sns.histplot(df["time_remaining"], bins=25, kde=True, ax=axes[1])
axes[1].set_title("Time Remaining Distribution")

plt.tight_layout()
plt.show()

# 6. Missed connection rate
df["delay_group"] = pd.cut(df["delay"], bins=5)

miss_rate = df.groupby(
    "delay_group", observed=True
)["missed"].mean()

plt.figure(figsize=(7, 4))
miss_rate.plot(kind="bar")
plt.title("Missed Connection Rate by Flight Delay")
plt.xlabel("Flight Delay")
plt.ylabel("Missed Rate")
plt.xticks(rotation=30)
plt.tight_layout()
plt.show()



# 7. Missed connection rate by time_remaining
df["time_group"] = pd.cut(df["time_remaining"], bins=5)

time_rate = df.groupby(
    "time_group", observed=True
)["missed"].mean()

plt.figure(figsize=(7, 4))
time_rate.plot(kind="bar")
plt.title("Missed-connection rate by time_remaining range")
plt.xlabel("Time Remaining (minutes)")
plt.ylabel("Missed Rate")
plt.xticks(rotation=30)
plt.tight_layout()
plt.show()


# 8. Missed connection rate by security_queue
df["queue_group"] = pd.cut(df["security_queue"], bins=5)

queue_rate = df.groupby(
    "queue_group", observed=True
)["missed"].mean()

plt.figure(figsize=(7, 4))
queue_rate.plot(kind="bar")
plt.title("Missed-connection rate by security_queue range")
plt.xlabel("Security Queue (passengers)")
plt.ylabel("Missed Rate")
plt.xticks(rotation=30)
plt.tight_layout()
plt.show()
