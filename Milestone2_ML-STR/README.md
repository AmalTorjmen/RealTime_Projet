# ML-STR – Milestone 2 : prédiction du risque de correspondance manquée

Projet STR « AI Smart Airport » – modèle ML qui estime la probabilité qu'une correspondance
soit manquée à partir de 9 variables (retard, passagers en correspondance, temps restant,
distance entre portes, file de sécurité, etc.). Données simulées (10 000 situations).

## Structure

```
ML-STR/
├── data/
│   ├── raw/dataset_connections.csv
│   └── processed/{train,test}_preprocessed.csv
├── preprocessing/   eda.py, preprocess.py, artifacts/scaler.pkl
├── training/        train.py, models/*.pkl, results/
├── testing/         test.py, figures/, results/
└── deployment/      export_model.py, c/ (inférence POSIX C)
```

| Dossier | Rôle | Entrées | Sorties |
|---|---|---|---|
| `preprocessing/` | EDA, split 80/20 stratifié, normalisation | `data/raw` | `data/processed`, `artifacts/scaler.pkl` |
| `training/` | validation croisée (train seulement), entraînement, sauvegarde | `data/processed/train_preprocessed.csv` | `models/*.pkl`, `results/` |
| `testing/` | métriques sur le test, matrices de confusion, ROC, latence | `data/processed/test_preprocessed.csv`, `training/models` | `results/`, `figures/` |
| `deployment/` | export de la régression logistique vers le C, validation, benchmark | `scaler.pkl`, `logistic_regression.pkl` | `c/model_lr.txt`, `c/test_vectors.csv` |

Le jeu de test n'est jamais lu par `training/`.

## Exécution (Python), depuis la racine `ML-STR/`

```bash
pip install -r requirements.txt
python preprocessing/preprocess.py   # 1. split + normalisation
python training/train.py             # 2. validation croisée + entraînement + sauvegarde
python testing/test.py               # 3. évaluation sur le jeu de test
python deployment/export_model.py    # 4. export du modèle vers le C
```

(`python preprocessing/eda.py` affiche l'analyse exploratoire, optionnel.)

## Déploiement POSIX C (Linux / WSL / macOS, gcc requis)

```bash
cd deployment/c
make check                  # compile et vérifie que le C reproduit sklearn (écart < 1e-6)
make && ./bench model_lr.txt   # mesure du temps d'inférence (base du WCET)
```

Utilisation dans le thread IA :

```c
#include "risk_model.h"

risk_model_t m;
risk_model_load(&m, "model_lr.txt");        /* UNE FOIS, avant de créer les threads */

double x[RISK_N_FEATURES];                  /* valeurs BRUTES, ordre de l'enum */
x[RISK_DELAY] = 20; x[RISK_N_CONNECTING] = 35; /* ... */
double risque = risk_model_predict(&m, x);  /* temps constant, thread-safe */
```

Le modèle retenu pour le temps réel est la **régression logistique** : 9 poids + un biais,
nombre d'opérations constant, aucune dépendance à Python. Lecture seule après chargement :
plusieurs threads peuvent appeler `risk_model_predict()` sans mutex.
