# Milestone 7 : distribution et communication entre nœuds

Projet STR - AI SMART AIRPORT (INSAT). Programme **indépendant** : il ne dépend d'aucun autre milestone.
Le modèle d'IA (`model/model_lr.txt`, `src/risk_model.c/.h`) est celui du milestone 2, sans modification.
Les profils de vols (TU701 ≈ 87 %, TU703 ≈ 63 %, TU702 ≈ 22 %), les seuils de priorité et le vieillissement
viennent du milestone 6. Le GateManager (mutex + sémaphore compteur) vient du milestone 4.

Le système est réparti sur **4 processus** qui ne partagent aucune mémoire et communiquent uniquement par
**messages TCP**. Ils tournent sur une seule machine (`make demo`) ou sur 4 machines (`node X --hosts ...`).

## Structure

```
Milestone7_STR/
├── src/
│   ├── milestone7.c        les 4 nœuds, la couche message, le scénario, l'étude de charge
│   ├── risk_model.c/.h     inférence de la régression logistique (milestone 2)
├── model/model_lr.txt      poids du modèle
├── scripts/plot_milestone7.py   analyse (latence par saut) + 4 figures
├── results/                CSV et sorties texte produits par le programme
├── figs/                   4 figures PNG du rapport
├── Dockerfile, compose.yaml, .dockerignore   partie 2 : un conteneur par nœud
├── docker/results/A..D/    CSV produits dans les conteneurs
├── Makefile
└── README.md
```

## Prérequis (Ubuntu)

```bash
sudo apt install build-essential python3-matplotlib
```

## Utilisation

```bash
make          # compile dans build/
make demo     # scénario TU701 sur 4 processus + mesure aller-retour (1000 PING/PONG par nœud)
make load     # étude de charge N = 1 ... 1000 vols simultanés (temps, débit, deadlines, cohérence)
make run      # demo + charge
make rt       # idem avec sudo : SCHED_FIFO actif (mesures finales)
make nort     # demo + charge SANS sudo dans results_nort/ (référence sans SCHED_FIFO, pour la figure 5)
make figs     # tableau de latence par saut + figures dans figs/ (la 5e si les CSV Docker existent)
make clean
```

### Sur plusieurs machines

Même binaire sur chaque machine. Les 4 adresses sont dans l'ordre A,B,C,D ; le nœud X écoute sur le port `7700 + X`
(7700 à 7703, à ouvrir dans le pare-feu). Lancer B, C et D d'abord (ordre indifférent), puis A, qui pilote le scénario :

```bash
# machine B, C, D (remplacer B par C ou D)
./build/milestone7 node B --hosts 192.168.1.10,192.168.1.11,192.168.1.12,192.168.1.13 --model model/model_lr.txt --tag demo
# machine A
./build/milestone7 node A --hosts 192.168.1.10,192.168.1.11,192.168.1.12,192.168.1.13 --scenario demo --tag demo
```

Les nœuds se connectent tous entre eux (12 connexions TCP), chacun prévient A (`READY`) quand ses liens sont prêts,
et A envoie `SHUTDOWN` à la fin. Chaque nœud écrit `<tag>_msgs_<X>.csv` dans son dossier courant.
Options : `--port p`, `--rounds n`, `--pings n`, `--tag t`.

## Architecture

| Nœud | Rôle | Threads | File d'entrée |
|---|---|---|---|
| **A** vols | possède l'état des vols et des portes (**seule source de vérité**), génère les événements, réserve les portes (GateManager) | 1 réception par lien + 2 workers | ordre d'arrivée |
| **B** IA | `risk_model_predict()` : événement de vol → risque de correspondance manquée (modèle chargé avant la connexion) | 1 réception par lien + 1 worker | ordre d'arrivée |
| **C** ordonnancement | calcule la classe de priorité à partir du risque (≥ 70 % → 2, ≥ 50 % → 1), décide des actions, envoie la décision | 1 réception par lien + 1 worker | priorité IA + vieillissement 80 ms |
| **D** passagers | traite le groupe en correspondance (temps de transfert, accompagnement) | 1 réception par lien + 1 worker | priorité IA (classe fixée par C) + vieillissement 80 ms |

A et B n'ont pas de décision à prioriser : ils servent les messages dans leur ordre d'arrivée. C et D, qui portent les
traitements à prioriser (énoncé : « C décide de traiter la situation comme prioritaire »), servent toujours le message de
plus haut rang : classe de risque IA, ou rang maximal si le message attend depuis plus de 80 ms (règles du milestone 6).
Les files d'entrée sont des tampons circulaires.

### Ordonnancement réparti (lien avec le cours, chapitre 9)

- **Placement partitionné** : chaque tâche est attachée à un nœud (processus) et ne migre jamais vers un autre nœud ; chaque
  nœud ordonnance ses propres threads comme un monoprocesseur.
- **Dans un nœud** : priorités fixes POSIX avec `SCHED_FIFO`, la politique temps réel de Linux qui applique des priorités
  fixes (comme RM/DM au milestone 5) : réception 85 > A 80/72 > B 75 > C 70 > D 65. Ce n'est **pas** une politique de traitement
  des vols « premier arrivé, premier servi » : c'est le mécanisme qui donne la priorité aux threads temps réel sur le reste du système.
- **Messages** : le cours modélise un message comme une tâche non préemptible dont la durée est le temps de transit.
  Ce temps est mesuré (`t_recv − t_send`, de 20 à 40 µs en moyenne) et reste négligeable devant les traitements des nœuds.
- **Deadline vérifiée** : événement → décision ≤ **100 ms** (deadline de T4, milestones 3 et 6).

Chaîne d'un vol (exemple de l'énoncé) :

```
A --FLIGHT_EVENT--> B --RISK--> C --GATE_REQ--> A --GATE_ASSIGNED--> C
                                  \--PAX_REQ--> D --PAX_DONE------> C --DECISION--> A
```

Un vol critique échange 7 messages, un vol « à surveiller » 5 (pas de recherche de porte), un vol à faible risque 3.

### Format d'un message (168 octets, taille fixe)

| Champ | Rôle |
|---|---|
| `id` | identifiant unique : `(nœud << 24) | compteur` |
| `type` | FLIGHT_EVENT, GATE_DOWN, RISK, GATE_REQ, GATE_ASSIGNED, PAX_REQ, PAX_DONE, DECISION, PING/PONG, STATE_REQ/REP, READY, SHUTDOWN |
| `src`, `dst` | origine et destination |
| `seq` | numéro de séquence sur le lien src → dst (détection des pertes et du désordre) |
| `corr` | id du message qui a provoqué celui-ci (traçabilité de la chaîne) |
| `t_event` | horodatage de l'événement initial (posé par A) |
| `t_send` | horodatage d'émission de ce message |
| `flight`, `name`, `x[9]`, `risk`, `prio`, `gate`, `value` | données nécessaires à la décision |

### Ce qui est mesuré

| Mesure | Formule | Horloge |
|---|---|---|
| communication d'un saut | `t_recv − t_send` | `CLOCK_MONOTONIC`, valable sur une seule machine |
| attente dans la file du nœud | `t_pop − t_recv` | locale au nœud |
| bout en bout | DECISION reçue par A − événement émis par A | horloge de A seule : valable aussi entre machines |
| aller-retour | PING → PONG, réponse immédiate dans le thread de réception | horloge de A seule |

### Cohérence de l'état réparti

1. **Un seul propriétaire par donnée** : seul A modifie les portes. C n'en garde qu'une vue, mise à jour par messages.
2. **Ordre et pertes** : TCP conserve l'ordre d'émission sur chaque lien ; chaque récepteur vérifie quand même les numéros de séquence.
3. **Concurrence locale** : les 2 workers de A réservent les portes en parallèle ; le GateManager (mutex à héritage de priorité
   + sémaphore compteur) empêche la double attribution.
4. **Vérification** : à la fin de la démo, A demande sa vue à C (`STATE_REQ`) et la compare au GateManager. À la fin de chaque
   rafale de charge : toutes les décisions reçues, sémaphore = nombre de portes libres = 20, aucune double attribution.

## Résultats (machine à 2 cœurs, 4 processus sur 127.0.0.1, SCHED_FIFO actif)

Sorties complètes : `results/run_output.txt` et `results/analyse_output.txt`.

**Scénario de l'énoncé** (G12 en panne, TU701/TU702/TU703 simultanés) :

| Vol | Risque | Priorité | Porte finale | Événement → décision |
|---|---|---|---|---|
| TU701 | 86,7 % | 2 (critique) | G15 (G12 en panne) | 0,99 ms (7 messages) |
| TU703 | 63,4 % | 1 | G22 | 1,33 ms (5 messages) |
| TU702 | 21,5 % | 0 | G20 | 0,53 ms (3 messages) |

Les trois événements sont émis du moins risqué au plus risqué, mais C traite TU701 en premier (attente en file 10 µs, contre
187 µs pour TU703 et 300 µs pour TU702) : l'IA influence réellement l'ordre de traitement sur le nœud décisionnel.
État cohérent : 3/3 décisions, 0 divergence entre la vue de C et A, sémaphore = portes libres, 0 erreur de séquence.

**Temps de communication** : aller-retour médian d'environ 40 µs pour chaque nœud (p99 de 64 à 72 µs), soit environ 20 µs
pour un aller simple d'un message de 168 octets.

**Effet du nombre de messages** (rafales de N vols, 5 rafales par point) :

| N vols | Messages | Débit | Comm. d'un saut (moy.) | Attente en file (moy.) | Bout en bout moyen |
|---|---|---|---|---|---|
| 1 | 3 | 10 400 msg/s | 41 µs | 0,03 ms | 0,29 ms |
| 10 | 48 | 16 600 msg/s | 33 µs | 0,28 ms | 1,8 ms |
| 100 | 498 | 18 000 msg/s | 36 µs | 3,2 ms | 15,5 ms |
| 1000 | 4 998 | 21 300 msg/s | 26 µs | 31 ms | 141 ms |

Le temps de transmission d'un saut **ne dépend pas** de N : il reste de 25 à 40 µs en moyenne. Ce qui augmente avec le nombre
de messages, c'est **l'attente dans les files des nœuds**, d'un facteur 1 000. Le débit plafonne autour de 21 000 msg/s,
limité par les traitements de C (0,1 ms) et de D (0,3 ms), pas par le réseau.

**Deadlines** (événement → décision ≤ 100 ms ; temps moyen et décisions en retard par classe) :

| N vols | Critiques | À surveiller | Faible risque |
|---|---|---|---|
| 100 | 11,3 ms, 0 retard | 21,8 ms, 0 retard | 13,6 ms, 0 retard |
| 200 | 17,7 ms, 0 retard | 38,0 ms, 0 retard | 28,7 ms, 0 retard |
| 500 | 40,8 ms, **0 retard** | 88,8 ms, 235 / 835 | 74,9 ms, 0 retard |
| 1000 | 120 ms, 911 / 1665 | 185 ms, 1665 / 1665 | 118 ms, 1228 / 1670 |

Jusqu'à N = 200, toutes les deadlines sont respectées. À N = 500, les vols critiques restent les plus rapides et ne manquent
aucune deadline. Les vols « à surveiller » sont les premiers en retard : comme les critiques, ils passent par D (0,3 ms par
groupe), mais avec une priorité plus faible ; les vols à faible risque, eux, n'ont pas besoin de D. À N = 1000, D doit
traiter environ 667 groupes, soit environ 200 ms de calcul : la deadline de 100 ms ne peut plus être tenue, quel que soit
l'ordre de traitement. Comme au milestone 6, l'IA protège les vols critiques mais ne crée pas de capacité.

## Figures

| Figure | Contenu |
|---|---|
| `fig7_1_sequence_demo.png` | diagramme de séquence réel du scénario TU701 (horodatages des CSV) |
| `fig7_2_rtt.png` | distribution des allers-retours A ↔ B, C, D |
| `fig7_3_latence_saut_vs_N.png` | communication et attente en file en fonction de N |
| `fig7_4_bout_en_bout_deadline.png` | bout en bout par classe de risque et deadlines manquées (100 ms) en fonction de N |
| `fig7_5_natif_docker.png` | natif avec et sans `SCHED_FIFO` contre Docker : aller-retour, communication d'un saut, bout en bout |

## Limites

- Les mesures d'un saut (`t_recv − t_send`) supposent une horloge commune : elles sont exactes sur une machine. Entre machines,
  seuls l'aller-retour et le bout en bout (mesurés par A seul) restent fiables, sauf si les horloges sont synchronisées (PTP).
- Sur 127.0.0.1, le « réseau » est la pile TCP du noyau : sur un vrai réseau local, il faut ajouter environ 0,1 à 0,5 ms par saut.
- Les messages sont des structures binaires : toutes les machines doivent avoir la même architecture (x86-64, little-endian).
- Aucune tolérance aux pannes : si un nœud tombe, le scénario s'arrête (pas de réélection ni de reprise). La panne est
  toutefois **détectée** : A signale le lien rompu, abandonne les attentes en cours (PING limité à 1 s, vérification d'état
  limitée à 2 s) et se termine avec le code 1 ; si A disparaît, B, C et D s'arrêtent seuls en écrivant leur trace.
- Les temps de C (0,1 ms), D (0,3 ms) et de la recherche de porte (0,2 ms) sont simulés par attente active ; seule l'inférence IA est réelle.
- Dans la démo, la priorité IA n'a d'effet que s'il y a une file d'attente : un vol critique a un chemin plus long (7 messages),
  donc sa décision peut arriver après celle d'un vol à faible risque. La priorité réordonne les files, elle ne supprime pas de sauts.

## Partie 2 : exécution dans des conteneurs Docker

Le même code (`src/milestone7.c`) tourne dans 4 conteneurs, un par nœud, reliés par un réseau bridge Docker (`m7net`).

```bash
sudo docker compose build
sudo docker compose up                                                    # scénario de l'énoncé + 1000 PING/PONG
sudo docker compose down
sudo env SCENARIO=load TAG=docker_load docker compose up --force-recreate  # étude de charge N = 1 ... 1000
sudo docker compose down
sudo chown -R $USER:$USER docker/results                                  # les CSV créés par Docker appartiennent à root
```

- `Dockerfile` : `ubuntu:24.04` + gcc, compilation avec les mêmes options que le `Makefile` ; `.dockerignore` limite le
  contexte envoyé au démon à `src/` et `model/`.
- `compose.yaml` : services `a`, `b`, `c`, `d` (noms `m7-a` à `m7-d`, déclarés aussi comme alias réseau pour être résolus
  par les autres conteneurs), résultats dans `docker/results/X/`, variables `SCENARIO` et `TAG` (par défaut `demo` et `docker_demo`).
- `SCHED_FIFO` : les conteneurs reçoivent le droit `CAP_SYS_NICE`, nécessaire pour les priorités temps réel. Chaque nœud indique
  dans son bilan (`SCHED_FIFO actif` ou `inactif`) si le noyau hôte l'a accepté ; sinon il continue en ordonnancement normal.
- B, C et D sont lancés en même temps que A : chacun réessaie ses connexions pendant 30 s. Si un conteneur s'arrête, A le signale,
  interrompt la mesure et se termine avec le code 1 ; les autres nœuds s'arrêtent seuls.

Résultats (même machine que la partie 1, Docker sans `SCHED_FIFO` effectif) :
- Scénario de l'énoncé : COHERENT (3/3 décisions, 0 divergence, 0 double attribution, 0 erreur de séquence) ;
  TU701 2,07 ms, TU703 1,81 ms, TU702 1,16 ms (première exécution, caches froids).
- Aller-retour médian : 28 µs (B), 33 µs (C), 12 µs (D) : la traversée du bridge Docker reste du même ordre qu'en local.
- Charge : débit plafonné vers 23 000 msg/s, cohérence OK pour tous les N ; aucune deadline manquée jusqu'à N = 200 ; à N = 500,
  0 retard pour les vols critiques et 127/835 pour les vols « à surveiller » ; à N = 1000, la capacité de D est dépassée
  (453/1665 retards critiques), comme en exécution native.

**Comparaison natif / Docker (figure 5, `make nort` puis `make figs`).** Pour isoler l'effet de Docker, la figure compare trois
exécutions du même code : natif avec `SCHED_FIFO`, natif sans `SCHED_FIFO` (`make nort`) et Docker.

- **Aller-retour au repos** : du même ordre dans les trois cas (12 à 42 µs de médiane). Le bridge Docker n'ajoute pas de coût mesurable.
- **Communication d'un saut en charge** : environ 30 µs en natif avec `SCHED_FIFO`, mais 250 à 900 µs sans `SCHED_FIFO`,
  **en natif comme dans Docker**. Le surcoût apparaît sur les liens qui arrivent aux nœuds chargés (A → B, B → C). Sans priorité
  temps réel, le thread de réception attend qu'un cœur se libère, pendant que les workers de C et D font leurs attentes actives.
  `t_recv − t_send` inclut donc ce délai de réveil. C'est l'ordonnancement, et non Docker, qui fait la différence.
- **Bout en bout** : presque identique dans les trois cas (116 à 141 ms à N = 1000), car il est limité par les traitements de C et D,
  pas par la communication.

Pour comparer Docker au natif, il faut donc comparer à `SCHED_FIFO` égal : vérifier la ligne « arrêt » de chaque conteneur.

Limites : une seule machine hôte (noyau et horloge partagés, donc les mesures d'un saut restent valables) ; ce n'est pas un vrai
réseau entre machines.
