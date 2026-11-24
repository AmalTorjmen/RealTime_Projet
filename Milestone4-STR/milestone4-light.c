/*
 * milestone4.c - Milestone 4 : sémaphores et accès concurrents (AI SMART AIRPORT)
 *
 * Exemple 1 : TU701 et TU702 demandent une porte EN MÊME TEMPS (deux threads).
 *             Portes : G12 indisponible, G15 et G18 libres.
 *             - sans synchronisation : les deux threads peuvent choisir G15 ;
 *             - avec un sémaphore qui protège la réservation : TU701 -> G15, TU702 -> G18.
 * Exemple 2 : 8 groupes de passagers demandent un bus, il n'y a que 5 bus.
 *             - sans synchronisation : plus de 5 bus peuvent être "utilisés" ;
 *             - avec un sémaphore compteur initialisé à 5 : jamais plus de 5.
 *
 * Compilation : gcc -O2 -Wall -pthread -o milestone4 milestone4.c
 * Exécution   : ./milestone4
 */
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <unistd.h>

#define NB_ESSAIS 1000
#define DELAI_US  1000     /* temps de "recherche" entre le test (porte libre ?) et la mise à jour */

/* ======================= EXEMPLE 1 : LES PORTES ======================= */

#define NB_PORTES 3
const char *NOM_PORTE[NB_PORTES] = { "G12", "G15", "G18" };
enum { LIBRE, OCCUPEE, INDISPONIBLE };

int etat_porte[NB_PORTES];          /* RESSOURCE PARTAGÉE */
int porte_du_vol[2];                /* résultat : porte obtenue par TU701 et TU702 */
const char *NOM_VOL[2] = { "TU701", "TU702" };

sem_t sem_portes;                   /* sémaphore binaire (valeur 1) qui protège la réservation */
int avec_synchro;                   /* 0 = sans synchronisation, 1 = avec */
int afficher;                       /* 1 = afficher le déroulement (première démonstration) */
pthread_barrier_t depart;           /* fait démarrer les deux threads au même instant */

int reserver_porte(int vol)
{
    if (avec_synchro) sem_wait(&sem_portes);          /* ---- début section critique ---- */

    int choisie = -1;
    for (int g = 0; g < NB_PORTES; g++)               /* 1. TEST : chercher une porte libre */
        if (etat_porte[g] == LIBRE) { choisie = g; break; }

    if (afficher && choisie >= 0)
        printf("  %s voit %s libre\n", NOM_VOL[vol], NOM_PORTE[choisie]);
    usleep(DELAI_US);                                 /* recherche / vérifications */

    if (choisie >= 0) etat_porte[choisie] = OCCUPEE;  /* 2. MISE À JOUR : la porte devient occupée */

    if (avec_synchro) sem_post(&sem_portes);          /* ---- fin section critique ---- */
    return choisie;
}

void *thread_vol(void *arg)
{
    int vol = *(int *)arg;
    pthread_barrier_wait(&depart);                    /* les deux demandes arrivent ensemble */
    porte_du_vol[vol] = reserver_porte(vol);
    return NULL;
}

/* Un essai : remet les portes à l'état initial, lance TU701 et TU702, renvoie 1 si conflit */
int essai_portes(void)
{
    etat_porte[0] = INDISPONIBLE;   /* G12 vient de tomber en panne */
    etat_porte[1] = LIBRE;          /* G15 */
    etat_porte[2] = LIBRE;          /* G18 */

    pthread_t t[2];
    int id[2] = { 0, 1 };
    pthread_barrier_init(&depart, NULL, 2);
    for (int i = 0; i < 2; i++) pthread_create(&t[i], NULL, thread_vol, &id[i]);
    for (int i = 0; i < 2; i++) pthread_join(t[i], NULL);
    pthread_barrier_destroy(&depart);

    return porte_du_vol[0] == porte_du_vol[1];        /* même porte pour deux vols = CONFLIT */
}

void exemple_portes(int synchro)
{
    avec_synchro = synchro;
    printf("\n--- Portes %s synchronisation ---\n", synchro ? "AVEC" : "SANS");

    afficher = 1;                                     /* une démonstration détaillée */
    int conflit = essai_portes();
    printf("  Resultat : TU701 -> %s, TU702 -> %s  %s\n",
           NOM_PORTE[porte_du_vol[0]], NOM_PORTE[porte_du_vol[1]],
           conflit ? "<-- CONFLIT : deux vols sur la meme porte !" : "(correct)");

    afficher = 0;                                     /* puis NB_ESSAIS répétitions */
    int nb_conflits = 0;
    for (int i = 0; i < NB_ESSAIS; i++) nb_conflits += essai_portes();
    printf("  Sur %d essais : %d conflits\n", NB_ESSAIS, nb_conflits);
}

/* ======================= EXEMPLE 2 : LES BUS ======================= */

#define NB_BUS       5
#define NB_DEMANDES  8

int bus_libres;                     /* compteur partagé (version SANS synchronisation) */
sem_t sem_bus;                      /* sémaphore compteur initialisé à 5 (version AVEC) */
int bus_en_service, max_en_service, refus;
pthread_mutex_t mutex_stats = PTHREAD_MUTEX_INITIALIZER;   /* protège seulement les statistiques */

void *thread_groupe(void *arg)
{
    (void)arg;
    int obtenu = 0;
    pthread_barrier_wait(&depart);

    if (avec_synchro) {
        obtenu = (sem_trywait(&sem_bus) == 0);        /* prend un bus s'il en reste, sinon refus */
    } else if (bus_libres > 0) {                      /* TEST */
        usleep(DELAI_US);
        bus_libres--;                                 /* MISE À JOUR (trop tard !) */
        obtenu = 1;
    }

    pthread_mutex_lock(&mutex_stats);
    if (obtenu) { bus_en_service++; if (bus_en_service > max_en_service) max_en_service = bus_en_service; }
    else refus++;
    pthread_mutex_unlock(&mutex_stats);

    if (obtenu) {
        usleep(3000);                                 /* transfert des passagers */
        pthread_mutex_lock(&mutex_stats);
        bus_en_service--;
        pthread_mutex_unlock(&mutex_stats);
        if (avec_synchro) sem_post(&sem_bus);         /* le bus est rendu */
        else bus_libres++;
    }
    return NULL;
}

void exemple_bus(int synchro)
{
    avec_synchro = synchro;
    bus_libres = NB_BUS;
    sem_init(&sem_bus, 0, NB_BUS);
    bus_en_service = max_en_service = refus = 0;

    pthread_t t[NB_DEMANDES];
    pthread_barrier_init(&depart, NULL, NB_DEMANDES);
    for (int i = 0; i < NB_DEMANDES; i++) pthread_create(&t[i], NULL, thread_groupe, NULL);
    for (int i = 0; i < NB_DEMANDES; i++) pthread_join(t[i], NULL);
    pthread_barrier_destroy(&depart);
    sem_destroy(&sem_bus);

    printf("  %s synchronisation : %d bus en service au maximum (sur %d), %d demandes refusees %s\n",
           synchro ? "AVEC" : "SANS", max_en_service, NB_BUS, refus,
           max_en_service > NB_BUS ? "<-- INCOHERENT" : "(correct)");
}

/* ======================= main ======================= */

int main(void)
{
    sem_init(&sem_portes, 0, 1);

    printf("=== EXEMPLE 1 : TU701 et TU702 demandent une porte en meme temps ===\n");
    printf("Etat initial : G12 indisponible, G15 libre, G18 libre\n");
    exemple_portes(0);
    exemple_portes(1);

    printf("\n=== EXEMPLE 2 : %d demandes simultanees pour %d bus ===\n", NB_DEMANDES, NB_BUS);
    exemple_bus(0);
    exemple_bus(1);

    sem_destroy(&sem_portes);
    return 0;
}