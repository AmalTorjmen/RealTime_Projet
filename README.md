# AI SMART AIRPORT - Milestone 5 : ordonnancement RM, DM et EDF

Simulateur d'ordonnancement temps réel **préemptif monoprocesseur** (résolution 1 µs),
écrit en C (POSIX). Il compare Rate Monotonic (RM), Deadline Monotonic (DM) et
Earliest Deadline First (EDF) sur les tâches du projet (T_gate, T1, T4, T3, T2).

## Fichiers

| Fichier | Rôle |
|---|---|
| `milestone5_sched.c` | Simulateur, tests de faisabilité, analyse du temps de réponse, étude de charge, benchmark |
| `plot_milestone5.py` | Génère les images PNG à partir des CSV produits par le programme C |
| `Makefile` | Compilation et raccourcis d'exécution |
| `out/` | Créé à l'exécution : fichiers CSV et images PNG |

## Prérequis

- Linux (testé sous Ubuntu), `gcc` et `make`
- Pour les images : `python3` avec `matplotlib` (`pip install matplotlib` si absent)

## Exécution rapide

```bash
make images
```

Cette commande compile le programme, exécute toutes les études (affichage dans le terminal),
écrit les CSV dans `out/` puis génère les six images PNG.

## Compilation et exécution détaillées

```bash
# Compilation (sans le Makefile)
gcc -O2 -Wall -Wextra -std=gnu11 -o milestone5 milestone5_sched.c -lm

# Exécution
./milestone5 [mode]
```

Avec le Makefile :

| Commande | Effet |
|---|---|
| `make` | compile uniquement |
| `make run` | compile et exécute tous les modes (`./milestone5 all`) |
| `make check` / `gantt` / `rta` / `load` / `bench` | compile et exécute un seul mode |
| `make images` | `make run` puis `python3 plot_milestone5.py` |
| `make clean` | supprime l'exécutable et le dossier `out/` |

## Modes du programme

| Mode | Contenu | Section du rapport |
|---|---|---|
| `check` | Tests de faisabilité (Liu-Layland, demande processeur EDF), puis simulation sur une hyperpériode : deadlines manquées, temps de réponse moyen et max, préemptions, taux d'occupation du CPU | 5.6 |
| `gantt` | Diagrammes temporels ASCII dans le terminal et export CSV (`out/seg_*.csv`, `out/miss_*.csv`, `out/tasks_*.csv`) | 5.3.3, 5.5.3 |
| `rta` | Temps de réponse RM/DM (avec et sans temps de blocage B du Milestone 4) et test EDF avec blocage | 5.6 |
| `load` | Étude de l'augmentation de la charge (tous les C multipliés par k) et charge maximale tolérée par politique ; export `out/load_*.csv` | 5.7 |
| `bench` | Coût moyen d'une décision d'ordonnancement (`clock_gettime`) | 5.8 |
| `all` | Tous les modes (valeur par défaut) | |

Pour copier un résultat dans le rapport, lancez le mode voulu et faites une capture du terminal,
par exemple `./milestone5 check` ou `./milestone5 rta`.

## Images produites (`out/`)

| Image | Contenu |
|---|---|
| `gantt_estime.png` | Gantt RM / DM / EDF, tâches réelles (C estimés, table 5.24), fenêtre 0 à 5 ms |
| `gantt_contraint.png` | Gantt RM / DM / EDF, exemple à deadlines contraintes (D < T), fenêtre 0 à 20 ms |
| `gantt_enonce.png` | Gantt RM / DM / EDF, exemple de l'énoncé, fenêtre 0 à 100 ms |
| `load_estime.png` | Deadlines manquées en fonction de U, tâches réelles (C estimés) |
| `load_mesure.png` | Idem avec les C max mesurés au Milestone 3 |
| `load_contraint.png` | Idem pour l'exemple D < T |

Légende des Gantt : triangle gris = activation, triangle rouge = deadline (affiché si D < T),
croix rouge = deadline manquée.

Si `python3 plot_milestone5.py` est lancé avant le programme C, il s'arrête avec un message demandant
de lancer `./milestone5 all` d'abord.

## Jeux de tâches simulés

| Identifiant | Description | U |
|---|---|---|
| `estime` | T_gate, T1, T4, T3, T2 avec les C estimés (table 5.24) | 3,45 % |
| `mesure` | Mêmes tâches avec les C max mesurés (Milestone 3, table 1.21) | 4,06 % |
| `contraint` | Exemple complémentaire à deadlines contraintes : ta (C=2, T=5, D=5), tb (C=2, T=8, D=3) ms | 65 % |
| `enonce` | Exemple de l'énoncé, lu comme T/C = 20/5, 50/10, 100/20 ms | 65 % |

## Personnalisation

Les paramètres se modifient en haut de `milestone5_sched.c` (unité : microsecondes) :

- **Tâches** : structures `SET_EST`, `SET_MES`, `SET_CON`, `SET_ENO`, champs `{nom, C, T, D, B}`.
  Si l'exemple de l'énoncé se lit C/T au lieu de T/C, corrigez `SET_ENO`.
- **Blocage** : le champ `B` de T4 vaut 39 136 µs (figure 1.22 du Milestone 4). Il n'intervient que dans le mode `rta`.
- **Règle secondaire** : en cas de priorités égales (RM/DM) ou de deadlines absolues égales (EDF),
  la tâche placée en premier dans le tableau l'emporte. L'ordre actuel (T_gate, T1, T4, T3, T2)
  donne la priorité à T1 sur T4.
- **Fenêtre des diagrammes** : champs `win_us`, `cell_us`, `step_us` de chaque jeu de tâches
  (et le dictionnaire `SETS` dans `plot_milestone5.py` pour les images).

Après modification de `milestone5_sched.c`, relancez `make images`.

## Hypothèses du modèle

- Un seul processeur, ordonnancement préemptif, tâches indépendantes, coût de changement de contexte nul.
- Activations synchrones à t = 0 (pire cas). Les tâches sporadiques sont simulées à leur MIT.
- Chaque tâche est séquentielle : si une instance n'est pas terminée à l'activation suivante, la nouvelle instance attend.
- Une deadline est comptée manquée si l'instance finit après `r + D`, ou si elle n'est pas terminée à la fin de l'hyperpériode.
- Le temps de blocage B n'est pas simulé : il est pris en compte dans les calculs analytiques du mode `rta`.
- La simulation n'utilise pas de threads `pthread` : POSIX n'offre pas EDF nativement, et la simulation donne des résultats reproductibles. `SCHED_FIFO` permettrait de mettre en œuvre RM et DM sur le système réel.

## Dépannage

| Problème | Solution |
|---|---|
| `ModuleNotFoundError: matplotlib` | `pip install matplotlib` |
| `Dossier out/ introuvable` | lancer d'abord `make run` ou `./milestone5 all` |
| Erreur de compilation sur `pow` | vérifier la présence de `-lm` en fin de commande `gcc` |
