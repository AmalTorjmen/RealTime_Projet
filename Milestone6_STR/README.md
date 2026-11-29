# Milestone 6 : ordonnancement intelligent base sur l'IA

Projet STR - AI SMART AIRPORT (INSAT). Programme **independant** : il ne depend d'aucun autre milestone.
Le modele d'IA (`model/model_lr.txt`, `src/risk_model.c/.h`) est celui du milestone 2, sans modification.

Le score de risque de correspondance manquee, calcule par l'IA (thread T3), decide dans quel ordre la tache de
decision T4 traite les vols. Deux executions identiques sont comparees : **FIFO** (reference) et **priorite IA**.

## Structure

```
Milestone6_STR/
├── src/
│   ├── milestone6.c        programme principal (threads POSIX, files, ordonnancement)
│   ├── risk_model.c/.h     inference de la regression logistique (milestone 2)
├── model/model_lr.txt      poids du modele
├── scripts/plot_milestone6.py   generation des figures
├── results/                CSV produits par le programme (demo_fifo, demo_ia, results_load)
├── figs/                   4 figures PNG du rapport
├── Makefile
└── README.md
```

## Prerequis (Ubuntu)

```bash
sudo apt install build-essential python3-matplotlib
```

## Utilisation

```bash
make          # compile dans build/
make demo     # 3 vols simultanes (TU701 ~87 %, TU703 ~63 %, TU702 ~22 %)
make load     # etude de charge : rafales de 3, 12, 24, 36, 48 vols
make run      # demo + charge
make rt       # idem avec sudo : ordonnancement SCHED_FIFO actif (mesures finales)
make figs     # regenere les 4 figures dans figs/ a partir de results/
make clean
```

Options du programme (appel direct, depuis `results/` pour que les CSV y soient ecrits) :

```bash
cd results && ../build/milestone6 all --model ../model/model_lr.txt [--aging ms] [--rounds n]
```

Sans `sudo`, le programme fonctionne quand meme (SCHED_OTHER) et l'indique en fin d'execution.

## Architecture

| Thread | Type | Role | SCHED_FIFO |
|---|---|---|---|
| GEN (main) | - | lance une rafale de N vols + une alerte de porte | 90 |
| T_gate | sporadique, D = 50 ms | alerte porte, file propre, jamais influencee par l'IA | 80 |
| T3 | sporadique | inference IA -> risque -> classe de priorite -> 3 demandes pour T4 | 75 |
| T4 | sporadique, D = 100 ms | decision : recherche de porte (1 ms), chemin (1 ms), notification (0,5 ms) | 70 |

Regle de priorite : risque >= 70 % -> 2 (critique), >= 50 % -> 1, sinon 0.
T4 sert d'abord le rang le plus eleve, puis le plus ancien. **Vieillissement** : une demande qui attend plus de 80 ms
passe devant toutes les autres. **Fenetre de decision** de 1 ms, identique en FIFO et en IA.

## Garanties temps reel

- L'IA ne change que l'**ordre de service** de la file de T4 (ni C, ni D, ni MIT).
- T_gate est hors de la file de T4 : sa priorite ne depend d'aucune prediction.
- Capacite : 1 + 2,5 N <= 100 ms, soit N <= 39 vols simultanes. Au-dela, aucune politique ne tient tout :
  l'IA choisit **qui** rate sa deadline, elle ne cree pas de capacite.

## Resultats (execution avec sudo, 12 coeurs)

| Experience | FIFO | IA |
|---|---|---|
| 3 vols : TU701 (87 %) | 8,6 ms | 3,6 ms |
| N = 36 : vols critiques (moyenne) | 77,4 ms | 17,3 ms |
| N = 48 : deadlines manquees | 90, toutes critiques | 100 (0 critique, 90 faibles, 10 moyens) |
| T_gate : deadlines manquees | 0 | 0 |

Detail dans `results/` et `figs/`.

## Limites

- Les temps de T4 sont simules (attente active) ; seule l'inference IA est reelle.
- Un seul thread de decision, trois profils de vols ; les erreurs du modele ne sont pas injectees.
- L'etape « recherche de porte » n'utilise pas encore le GateManager du milestone 4.
