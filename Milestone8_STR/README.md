# Milestone 8 : intégration complète et scénarios de charge

Projet STR - AI SMART AIRPORT (INSAT). Ce milestone réunit toutes les parties dans **une seule démonstration** : le système
fonctionne de bout en bout, de l'événement à la décision, en passant par le traitement concurrent, la prédiction IA, la
synchronisation, l'ordonnancement et la communication entre nœuds. Il est testé en situation normale et en surcharge.

Programme **indépendant** : seuls le modèle IA du milestone 2 (`model/model_lr.txt`, `src/risk_model.c/.h`) sont copiés.
Pour préparer la présentation orale, voir **[DEMO.md](DEMO.md)**.

## Ce que chaque milestone apporte au système final

| Milestone | Repris dans le M8 |
|---|---|
| M1 cadrage | entités (vols, portes, bus, file de sécurité), tâches immédiates et différées (T_log) |
| M2 modèle IA | régression logistique exécutée par T3 sur le nœud B, à chaque nouvelle information |
| M3 threads POSIX | T1 et T2 périodiques (`clock_nanosleep` absolu), T_gate, T3 et T4 sporadiques ; paramètres T, D, C du tableau 1.21 ; mesure de C et de R pour chaque exécution |
| M4 synchronisation | moniteur GateManager (mutex à héritage de priorité + sémaphore des portes libres), sémaphore des bus (5), deux threads de réservation T4a et T4b, attentes bornées (80 ms) |
| M5 ordonnancement | **politique choisie : Deadline Monotonic**, priorités `SCHED_FIFO` calculées à partir des deadlines |
| M6 ordonnancement intelligent | la file du nœud décisionnel C est servie par classe de risque IA + vieillissement 80 ms |
| M7 distribution | 4 processus sans mémoire partagée, messages TCP horodatés, cohérence vérifiée, détection de panne, Docker |

## Structure

```
Milestone8_STR/
├── src/milestone8.c            le système complet (4 nœuds, tâches, synchronisation, scénarios, bilans)
├── src/risk_model.c/.h         inférence du modèle IA (milestone 2)
├── model/model_lr.txt          poids du modèle
├── scripts/plot_milestone8.py  4 figures
├── scripts/ui_server.py, ui/index.html   interface web (tableau de bord)
├── results/                    sorties et CSV de chaque scénario
├── figs/                       figures du rapport
├── Dockerfile, compose.yaml, .dockerignore   un conteneur par nœud
├── Makefile, README.md, DEMO.md
```

## Utilisation

```bash
sudo apt install build-essential python3-matplotlib
make                       # compile dans build/
make demo                  # scénario de l'énoncé (10:05 retard, 10:06 G12 indisponible, 10:07 file de 120 personnes)
make prof RETARD=25 PORTE=G12 FILE=150     # même scénario avec les valeurs choisies par le professeur
make interactif            # le professeur tape les événements : retard TU701 25 | panne G12 | file 150 | fin
make simultane             # tous les événements au même instant, deux vols perdent leur porte en même temps
make nosync                # même scénario SANS mutex ni sémaphore : montre l'attribution incohérente
make surcharge             # N = 10, 20, 40, 80, 160, 320 vols perturbés au même instant
make scenarios             # tous les scénarios non interactifs, sorties dans results/<scénario>_sortie.txt
make rt                    # idem avec sudo : priorités SCHED_FIFO actives (mesures finales)
make figs                  # figures dans figs/
make ui                    # interface web (voir plus bas)
```

Sans `sudo`, le programme fonctionne mais sans priorités temps réel : le bilan l'indique (« SCHED_FIFO inactif »).
Options du programme : `--retard min`, `--porte Gnn`, `--file n`, `--speed ms` (durée réelle d'une minute simulée,
1000 par défaut), `--levels 10,20,...`, `--nosync`, `--port p`, `--tag t`.

**Docker** (un conteneur par nœud, réseau bridge) :
```bash
sudo docker compose build
sudo docker compose up                                                   # scénario de l'énoncé
sudo env SCENARIO=simultane docker compose up --force-recreate           # ou normal, retard, porte, surcharge
sudo env SCENARIO=enonce ARGS="--retard 25 --file 150" docker compose up --force-recreate
sudo docker compose down
```

**Plusieurs machines** : `./build/milestone8 node B|C|D --hosts hA,hB,hC,hD`, puis
`./build/milestone8 node A --hosts ... --scenario enonce` (ports 7800 à 7803).

## Interface web (tableau de bord)

```bash
make ui                    # terminal 1 : serveur sur http://localhost:8080 (Python, bibliothèque standard)
sudo make demo             # terminal 2 : n'importe quel scénario, y compris make interactif
```

La page suit automatiquement la dernière exécution et se met à jour pendant qu'elle tourne :
- les 4 nœuds et leur dernière action ;
- chaque vol : risque prédit (seuils 50 et 70 %), classe, porte, bus, accompagnement, version de la décision ;
- les portes (libre, occupée, en panne, **double attribution** en mode `nosync`), les bus et la valeur des sémaphores ;
- la chronologie des 4 nœuds, regroupée par événement, filtrable par nœud ;
- le temps de réaction de chaque événement comparé à son budget, puis, à la fin, le tableau des tâches (R max / D) ;
- pour la surcharge, le tableau des paliers (attente des demandes critiques et faibles dans la file de C).

Les données viennent du journal structuré `results/<scénario>_ui_<nœud>.jsonl` écrit par T_log (tâche différée) : l'interface
ne ralentit pas les tâches temps réel. Elle lit aussi les exécutions passées (liste déroulante). Prévue pour le mode local ;
en Docker ou sur plusieurs machines, chaque nœud écrit ses fichiers dans son propre dossier.

## Architecture finale

| Nœud | Tâches | File de messages |
|---|---|---|
| **A** vols et ressources | GEN (événements extérieurs), T1, T_gate, T4a et T4b (réservations), état des vols, GateManager, bus | priorité IA |
| **B** IA | T3 : prédiction du risque de correspondance manquée (modèle du M2) | ordre d'arrivée |
| **C** décision | T4 : fixe la classe de risque, décide des actions (porte, bus, passagers), émet la décision | **priorité IA + vieillissement** |
| **D** passagers | T2 : surveillance de la file de sécurité ; T_pax : traitement du groupe en correspondance | priorité IA |

Chaînes de traitement (chaque flèche est un message TCP horodaté) :

```
retard : GEN -> T1 -FLIGHT_EVENT-> T3 -RISK-> T4 -BUS_REQ / GATE_REQ-> T4a/b -> T4 -DECISION-> A
                                               \-PAX_REQ-> T_pax -PAX_DONE-> T4
porte  : GEN -> T_gate -GATE_ALERT-> T4 -GATE_REQ-> T4a/b (GateManager) -> T4 -DECISION-> A
                       \-FLIGHT_EVENT-> T3 (la porte a changé : nouveau risque)
file   : GEN -capteur-> D, T2 -QUEUE_ALERT-> T3 (réévaluation de tous les vols connus) -> T4 ...
```

### Tâches et politique d'ordonnancement

| Tâche | Nœud | Type | T / MIT | D | C | Criticité | Priorité (DM) |
|---|---|---|---|---|---|---|---|
| T_gate | A | sporadique | 50 ms | 50 ms | 0,5 ms | critique | 90 |
| T1 | A | périodique | 100 ms | 100 ms | 1 ms | haute | 88 |
| T4 | C | sporadique | 100 ms | 100 ms | 1 ms | haute | 86 |
| T4a, T4b | A | sporadique | 100 ms | 100 ms | 2 ms (dont 1,5 ms de consultation des portes) | haute | 86 |
| T_pax | D | sporadique | 100 ms | 100 ms | 0,5 ms | haute | 86 |
| T3 | B | sporadique | 200 ms | 200 ms | 0,1 ms + inférence | moyenne | 84 |
| T2 | D | périodique | 500 ms | 500 ms | 2 ms | moyenne | 82 |
| T_log | tous | apériodique (différée) | - | - | - | - | SCHED_OTHER |

- **Entre threads : Deadline Monotonic.** La priorité `SCHED_FIFO` de chaque tâche est calculée à partir de sa deadline
  (plus courte = plus prioritaire) ; à deadline égale, T1 passe avant T4, comme au M5. Avec D = T, RM donnerait le même ordre.
  GEN (95, simule le monde extérieur) et RX (92, réception des messages, très courte) sont au-dessus.
- **Dans le nœud décisionnel : priorité IA (M6).** Quand plusieurs demandes attendent, C sert la plus risquée
  (classe 2 si risque ≥ 70 %, 1 si ≥ 50 %, sinon 0) ; une demande qui attend depuis plus de 80 ms passe en tête
  (vieillissement). La priorité IA n'est pas RM, DM ou EDF : elle ne dépend ni de la période ni de l'échéance, mais du risque prédit.
- **Placement partitionné entre nœuds** (cours, chapitre 9) : chaque tâche reste sur son nœud. Sur une même machine,
  Linux répartit les processus sur les cœurs (global entre cœurs).
- **Inversion de priorité** : tous les mutex (files, journal, GateManager, état) utilisent l'héritage de priorité.
- **Journal** : les tâches temps réel n'écrivent jamais sur la console ; T_log (tâche différée, `SCHED_OTHER`) affiche et enregistre.
- **Budget de bout en bout** : chaque message hérite de l'échéance de la tâche qui le reçoit (cours, chapitre 9). Le budget
  d'une décision est la somme des deadlines des tâches traversées ; il est transporté dans le message et comparé au temps mesuré.

### Synchronisation et cohérence

- **Portes** : `gm_reserve` prend d'abord un jeton du sémaphore `free_count` (attente bornée à 80 ms), puis cherche et
  marque la porte sous le mutex du GateManager. Le sémaphore seul ne suffit pas : c'est le mutex qui empêche deux threads
  de choisir la même porte. `make nosync` retire les deux et montre la double attribution.
- **Bus** : sémaphore compteur (5 bus) ; s'il n'y en a plus, refus immédiat (M4).
- **État réparti** : seul A modifie les portes et les bus. À la fin de chaque scénario, A compare la vue de C à son
  GateManager et à ses bus ; il vérifie aussi que le sémaphore vaut le nombre de portes réellement libres.

## Résultats (machine à 2 cœurs, 4 processus sur 127.0.0.1, SCHED_FIFO actif)

Sorties complètes : `results/<scénario>_sortie.txt`, chronologies triées : `results/<scénario>_chronologie.txt`.

**Scénario de l'énoncé** : TU701 obtient finalement **G15**, un bus dédié et un accompagnement prioritaire.

| Heure | Événement | Risque de TU701 | Décision | Temps de réaction | Budget |
|---|---|---|---|---|---|
| 10:05 | retard de 20 min | 87,6 % (critique) | bus dédié + accompagnement, porte G12 | 53,4 ms | 600 ms |
| 10:06 | G12 indisponible | 94,0 % | **G15** réservée (sémaphore 2 → 1) | 4,3 ms | 350 ms |
| 10:07 | file de 120 personnes | 99,8 % | nouveau temps de transfert (11,6 min) | 254,3 ms | 1 000 ms |

Le temps de réaction comprend l'attente du prochain réveil de la tâche périodique qui détecte l'événement. Les réveils de
T1 et de T2 sont décalés d'une demi-période par rapport aux minutes simulées : cette attente vaut donc 50 ms pour un retard
(T1) et 250 ms pour la file (T2), c'est-à-dire le cas moyen, et la démonstration est reproductible. Le reste, environ 4 ms,
est le traitement de la chaîne sur les 4 nœuds ; une panne de porte, traitée par la tâche sporadique T_gate, n'attend pas.
Aucune tâche ne dépasse 2,2 % de sa deadline ; tout est cohérent.

**Événements simultanés** : les trois vols réagissent en parallèle ; TU701 et TU702 perdent leur porte au même instant et
obtiennent G15 et G18, sans conflit. Quand la file passe à 120, TU703 devient critique ; dans la file de C, une demande
critique est alors servie avant une demande plus ancienne (ligne « servie avant … » de la chronologie). **Sans
synchronisation** (`make nosync`), G15 est donnée aux deux vols : le bilan affiche « double attribution = 1 » et « INCOHERENT ».

**Surcharge** (N vols retardés et N/10 portes en panne au même instant ; N double à chaque palier) :

| N vols | Attente dans la file de C (critiques / faibles) | Réaction moyenne | Jobs hors deadline | Décisions hors budget |
|---|---|---|---|---|
| 10 | 1,5 / 5,2 ms | 17 ms | 0 | 0 / 10 |
| 40 | 1,4 / 10,6 ms | 40 ms | 0 | 0 / 40 |
| 80 | 2,1 / 26,5 ms | 76 ms | 0 | 0 / 80 |
| 160 | 2,2 / 16,4 ms | 150 ms | 16 (T3) | 0 / 160 |
| 320 | 1,8 / 28,0 ms | 243 ms | 176 (175 pour T3) | 12 / 320 |

- **Quand le nombre d'événements double, le temps de réaction double** : la capacité des nœuds est la limite, pas le réseau.
- **L'IA protège les vols critiques dans la file de décision** : leur attente reste autour de 2 ms à tous les paliers,
  alors que celle des vols faibles augmente avec la charge (de 5 à 26,5 ms entre 10 et 80 vols). Au-delà, les demandes
  qui attendent depuis plus de 80 ms passent en tête (vieillissement, comme au M6) : l'attente des faibles devient irrégulière.
  Le temps total d'un vol critique reste cependant proche de celui des autres, car sa décision attend aussi les réponses
  de A (bus) et de D (passagers) : 7 messages contre 3.
- **En surcharge, Deadline Monotonic sacrifie la tâche de plus longue deadline sur ce chemin** : T3 (IA, D = 200 ms) manque
  ses échéances la première. Sur cette machine à 2 cœurs, les 4 nœuds partagent les processeurs : T3, moins prioritaire que
  T4, T_pax et T4a/b, attend qu'un cœur se libère. Sur une machine où chaque nœud dispose de ses propres cœurs, cet effet
  devrait disparaître : à vérifier avec `make rt`.

## Figures

| Figure | Contenu |
|---|---|
| `fig8_1_chronogramme_enonce.png` | exécution réelle de chaque tâche après chaque événement du scénario de l'énoncé |
| `fig8_2_temps_reponse.png` | temps de réponse maximal de chaque tâche comparé à sa deadline (énoncé, simultané, surcharge) |
| `fig8_3_surcharge.png` | attente dans la file de C par classe, temps de réaction et deadlines manquées en fonction de N |
| `fig8_4_reaction_evenements.png` | temps de réaction de chaque événement comparé au budget de sa chaîne |

## Limites

- Les temps d'exécution des tâches (C) sont simulés par attente active (ou bloquante pour la consultation des portes) ;
  seule l'inférence IA est réelle.
- Le temps simulé est compressé (1 minute = 1 s par défaut) ; les temps de réaction sont des millisecondes réelles.
- Les mesures entre nœuds supposent une horloge commune : elles sont exactes sur une machine (natif ou Docker). Entre
  machines, seuls les temps mesurés par A (événement → décision) restent fiables.
- Pas de reprise après panne : la perte d'un nœud est détectée, signalée, et le scénario s'arrête (code de sortie 1).
- La priorité IA s'applique quand plusieurs demandes attendent ; elle ne raccourcit pas une chaîne (un vol critique échange plus de messages).
- Le modèle IA peut se tromper (M2 : 9,1 % de correspondances manquées non détectées) : l'IA aide à décider, les priorités
  et les deadlines garantissent les contraintes temporelles.
