# AI SMART AIRPORT --- Tests & Validation

1.  **Compilation :**
    `gcc -Wall -Wextra -O2 -pthread mile1.c -o airport -lm`, puis
    exécution avec `./airport`.
2.  **Tests fonctionnels :** vérifier les trois événements (retard,
    panne de porte et augmentation de la file de sécurité) ainsi que les
    décisions automatiques.
3.  **Tests de ressources :** vérifier la réaffectation des portes, la
    disponibilité des bus et le traitement des situations extrêmes.
4.  **Tests de concurrence :** utiliser ThreadSanitizer
    (`-fsanitize=thread`) pour détecter les accès concurrents et
    vérifier la synchronisation des six threads.
5.  **Tests de performance :** mesurer la latence moyenne et maximale
    avec `clock_gettime(CLOCK_MONOTONIC)`.
6.  **Test de charge :** augmenter le nombre d'événements (ex. 100) pour
    vérifier la stabilité, l'absence de blocage et la bonne
    communication entre les threads.
