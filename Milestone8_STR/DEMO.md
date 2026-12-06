# Guide de la démonstration finale (milestone 8)

Durée visée : 10 à 12 minutes, puis les questions. Toutes les commandes se lancent depuis `Milestone8_STR/`.

## 1. Avant de passer devant le jury

```bash
make                      # compile
sudo -v                   # pour que les priorités temps réel (SCHED_FIFO) soient actives
make rt                   # lance tous les scénarios une fois (≈ 30 s) : results/ est rempli
make figs                 # figures à jour dans figs/
```

- `make rt` remplit aussi `results/surcharge_levels.csv` : le bilan de la démo pourra alors répondre tout seul à la
  question « que se passe-t-il si le nombre d'événements double ? ».
- Terminal large (au moins 160 colonnes) et police lisible ; garder `figs/` ouvert dans une visionneuse.
- Si un port est déjà pris (exécution précédente encore en cours de fermeture) : `sudo make demo ARGS="--port 7900"`.
- Vérifier dans le bilan : « ordonnancement SCHED_FIFO : A actif, B actif, C actif, D actif ». Sinon, relancer avec `sudo`.

## 1 bis. Interface web (recommandé pour le jury)

Dans un premier terminal : `make ui`, puis ouvrir http://localhost:8080 dans le navigateur (à côté du terminal).
Chaque scénario lancé ensuite apparaît en direct : barres de risque des vols, portes et sémaphores, chronologie par
événement, temps de réaction. Avec `sudo make nosync`, la porte attribuée deux fois apparaît en orange avec les deux vols.
En cas de souci réseau ou de navigateur, la console contient exactement les mêmes informations.

## 2. Déroulé proposé

### a) Architecture (1 min) - `sudo make demo`, haut de la sortie

Le programme affiche d'abord le tableau des tâches. Points à dire :
- 4 nœuds = 4 processus sans mémoire partagée, reliés par TCP : A vols et ressources, B IA, C décision, D passagers ;
- chaque tâche a ses paramètres T, D, C (rapport, tableau 1.21) ; **politique choisie : Deadline Monotonic** :
  la priorité `SCHED_FIFO` est calculée à partir de la deadline (T_gate 90 > T1 88 > T4 86 > T3 84 > T2 82) ;
- dans le nœud décisionnel, l'IA choisit l'ordre des demandes en attente (priorité par risque + vieillissement 80 ms).

### b) Scénario de l'énoncé (3 min) - `sudo make demo`

Lignes en direct (nœud A) : l'événement, sa détection, la réservation, la décision. Puis le bilan :

1. **Chronologie consolidée des 4 nœuds** : suivre la chaîne de 10:05 (T1 → T3 → T4 → bus et passagers → décision),
   puis 10:06 (T_gate → T4 → GateManager → G15), puis 10:07 (T2 → T3 réévalue → T4 → nouveau transfert).
   Montrer le risque de TU701 qui monte : 87,6 % → 94,0 % (porte perdue) → 99,8 % (file de 120).
2. **Décision finale** : TU701 → G15, bus dédié, accompagnement prioritaire.
3. **Temps de réaction par événement**, comparé au budget de sa chaîne (somme des deadlines des tâches traversées).
4. **Temps de réponse de toutes les tâches** : aucune ne dépasse quelques % de sa deadline.
5. **Synchronisation et cohérence** : sémaphore des portes 2 → 1, aucune double attribution, vue de C = A.

Figure à montrer : `fig8_1_chronogramme_enonce.png` (exécution réelle des tâches après chaque événement).

### c) Concurrence et sémaphores (2 min) - `sudo make simultane` puis `sudo make nosync`

- `simultane` : tous les événements au même instant ; TU701 et TU702 perdent leur porte en même temps. Les deux
  threads T4a et T4b réservent en parallèle : G15 pour l'un, G18 pour l'autre, « COHERENT ».
  Si la ligne affiche « sémaphore 2 → 0 » pour une seule réservation, c'est que l'autre thread a pris le second jeton
  au même moment : c'est la preuve de la concurrence.
- `nosync` : même scénario sans mutex ni sémaphore : G15 est donnée aux deux vols, « double attribution = 1 »,
  « INCOHERENT ». La seule différence entre les deux exécutions est la synchronisation.
- Dans `simultane`, montrer aussi la ligne « servie avant … demande(s) plus ancienne(s) » : quand la file passe à 120,
  TU703 devient critique et C traite une demande critique avant une demande arrivée plus tôt.

### d) Surcharge (2 min) - résultat de `make rt` (ou `sudo make surcharge`, ≈ 10 s)

Montrer le tableau et `fig8_3_surcharge.png` :
- le temps de réaction double quand le nombre d'événements double (la capacité des nœuds est la limite) ;
- l'attente des demandes critiques dans la file de C reste autour de 2 ms, celle des faibles augmente : l'IA protège ;
  à 320 vols, l'écart se réduit car le vieillissement (80 ms) fait passer les demandes anciennes en tête ;
- à 160 puis 320 vols, les premières deadlines manquées concernent T3 (D = 200 ms, la plus longue de la chaîne) :
  Deadline Monotonic sacrifie d'abord les tâches les moins urgentes ; l'IA protège mais ne crée pas de capacité.

### e) Limites (1 min) - fin du README

Temps d'exécution simulés (sauf l'IA), une seule machine pour les mesures fines, pas de reprise après panne (mais
détection), erreurs possibles du modèle IA.

## 3. Démonstration pilotée par le professeur

L'énoncé propose : retard de 25 minutes sur TU701, G12 indisponible, file de sécurité à 150 personnes.

**Option 1, interactive** (le professeur tape lui-même) :
```bash
sudo make interactif
retard TU701 25
panne G12
file 150
fin
```
Attendre environ une seconde entre deux commandes. Le bilan complet s'affiche après `fin`.

**Option 2, scénario paramétré** (plus sûr si le temps est compté) :
```bash
sudo make prof RETARD=25 PORTE=G12 FILE=150
```

**Docker** (si demandé) : `sudo env SCENARIO=enonce ARGS="--retard 25 --file 150" docker compose up --force-recreate`.

## 4. Questions de l'énoncé : où trouver la réponse

Le bilan contient un bloc « Réponses aux questions de la démonstration », calculé à partir de l'exécution.

| Question | Réponse | Où la montrer |
|---|---|---|
| Quelle tâche était critique ? | T_gate (alerte porte), D = 50 ms, la plus courte ; le vol critique est TU701 (risque ≥ 70 %) | tableau des tâches ; bloc réponses |
| Quelle était sa deadline ? | 50 ms ; temps de réponse mesuré < 1 ms | tableau « Temps de réponse de toutes les tâches » |
| Pourquoi cette tâche a-t-elle été exécutée avant une autre ? | entre threads : priorité DM (deadline plus courte) avec préemption `SCHED_FIFO` ; dans C : classe de risque IA, puis ancienneté | bloc réponses ; ligne « servie avant N demandes » (scénario simultané) |
| Quelle ressource était protégée par le sémaphore ? | les portes (`free_count`, + mutex du GateManager) et les bus (sémaphore de 5 bus) | lignes « GateManager » et « bus » ; bilan synchronisation ; `make nosync` |
| Quel a été le temps de réponse ? | événement → décision : environ 4 ms pour une porte (T_gate est sporadique) ; environ 55 ms pour un retard, dont 50 ms d'attente du réveil de T1 ; environ 255 ms pour la file, dont 250 ms d'attente du réveil de T2 | tableau « temps de réaction » ; `fig8_4` |
| Que se passe-t-il si le nombre d'événements double ? | le temps de réaction double ; les vols critiques restent servis en premier ; au-delà de 160 vols, T3 manque des deadlines | dernière ligne du bloc réponses ; `make surcharge` ; `fig8_3` |

## 5. Autres questions probables

- **Pourquoi DM et pas EDF ?** Au M5, EDF tient un peu plus de charge (aucune échéance manquée jusqu'à 16 vols, contre 15
  pour DM) mais se dégrade plus vite en surcharge (effet domino) ; DM est optimal parmi les priorités fixes quand D ≤ T, et `SCHED_FIFO` l'implémente
  directement sous Linux. Avec D = T, RM et DM donnent le même ordre.
- **La priorité IA, c'est RM, DM ou EDF ?** Non : elle dépend du risque prédit, pas de la période ni de l'échéance. Elle
  agit à un autre niveau (le choix de la demande suivante dans C), les threads restent ordonnancés par DM.
- **Prédiction IA contre garanties temps réel ?** L'IA décide de l'ordre et des actions ; les deadlines, les priorités et
  les attentes bornées (80 ms) garantissent les délais même si l'IA se trompe.
- **Pourquoi 50 ms pour détecter un retard ?** T1 est périodique (100 ms) : l'événement attend son prochain réveil, en
  moyenne une demi-période (les réveils sont décalés de T/2 pour que la démonstration soit reproductible). Au pire, 100 ms ;
  le budget de la chaîne en tient compte.
- **Et si un nœud tombe ?** A détecte le lien rompu, l'indique, arrête la mesure et se termine avec le code 1 ; les
  autres nœuds s'arrêtent seuls. Il n'y a pas de reprise automatique.
- **Comment éviter l'inversion de priorité ?** Tous les mutex utilisent l'héritage de priorité ; aucun thread ne tient deux
  mutex à la fois ; les attentes sur les sémaphores sont bornées.
- **Pourquoi T_log ?** Un `printf` peut bloquer ; les tâches temps réel déposent leurs lignes dans un tampon et une tâche
  différée les affiche : la journalisation n'allonge pas leurs temps de réponse.
