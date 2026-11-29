/*
 * milestone6.c - Milestone 6 : ordonnancement intelligent base sur l'IA (AI SMART AIRPORT)
 *
 * PROGRAMME INDEPENDANT (il ne depend d'aucun autre milestone : seuls risk_model.c/.h et
 * model_lr.txt, le modele du milestone 2, sont copies dans ce dossier).
 *
 * IDEE
 *   Le score de risque de correspondance manquee, calcule par l'IA (T3), decide dans QUEL ORDRE
 *   la tache de decision T4 traite les vols. On compare deux executions identiques :
 *     - FIFO : T4 sert les demandes dans l'ordre d'arrivee (reference, sans IA) ;
 *     - IA   : T4 sert d'abord le risque le plus eleve (priorite intelligente).
 *
 * ARCHITECTURE (4 threads POSIX + le programme principal qui joue le generateur d'evenements)
 *   GEN (main)  lance une rafale de N vols au meme instant + une alerte de porte
 *   T3          SPORADIQUE  IA : risk_model_predict() -> risque -> classe de priorite -> 3 demandes pour T4
 *   T4          SPORADIQUE  decision, une demande = une etape d'un vol :
 *                             recherche de porte (1,0 ms) -> calcul du chemin (1,0 ms) -> notification (0,5 ms)
 *   T_gate      SPORADIQUE  alerte porte indisponible (D = 50 ms) : file PROPRE, priorite FIXE,
 *                           jamais influencee par l'IA
 *
 * GARANTIES TEMPS REEL (l'IA aide a decider, l'ordonnancement garantit) :
 *   1. L'IA ne change que l'ORDRE de service dans la file de T4. Elle ne change ni C, ni D, ni MIT.
 *      Priorites SCHED_FIFO (si sudo) : GEN 90 > T_gate 80 > T3 75 > T4 70. T4 attend une fenetre de
 *      decision de 1 ms (la meme en FIFO et en IA) pour que T3 ait classe toute la rafale.
 *   2. Vieillissement (aging) : une demande qui attend plus de AGING_MS est servie en premier,
 *      quelle que soit sa priorite. Aucun vol a faible risque ne peut etre repousse indefiniment.
 *   3. T_gate n'est pas dans la file de T4 : sa priorite est fixe (SCHED_FIFO 80 si les droits le
 *      permettent), donc independante de toute prediction.
 *   4. En surcharge (demande totale > deadline), aucune politique ne peut tout tenir : l'IA choisit
 *      QUI est sacrifie, elle ne cree pas de capacite de calcul.
 *
 * Compilation : make            (gcc -O2 -Wall -Wextra -std=gnu11 -pthread ... -lm)
 * Execution   : ./milestone6 [demo|load|all] [--model f] [--aging ms] [--rounds n]
 */
#define _GNU_SOURCE
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "risk_model.h"

/* ------------------------------------------------------------------ parametres */
#define QCAP        1024
#define MAXN        64          /* vols max par rafale        */
#define MAXR        40          /* rafales max par experience */
#define NSTEPS      3
#define SEUIL_CRIT  0.70        /* risque >= 70 % -> priorite 2 (critique)   */
#define SEUIL_SURV  0.50        /* risque >= 50 % -> priorite 1 (surveiller) */
#define D_T4_MS     100         /* deadline de la decision complete d'un vol (deadline de T4, milestone 3) */
#define D_GATE_MS   50          /* deadline de T_gate                         */
#define GATE_C_US   500
#define BATCH_US    1000        /* fenetre de decision de T4 (1 ms, la meme pour FIFO et IA) */

static const char *STEP_NAME[NSTEPS] = { "recherche porte", "calcul chemin", "notification" };
static const long  STEP_US[NSTEPS]   = { 1000, 1000, 500 };      /* C estimes (simules) = 2,5 ms par vol */

static long g_aging_ns = 80L * 1000000L;     /* 0 = vieillissement desactive */
static int  g_rt_ok;                         /* 1 si SCHED_FIFO obtenu       */

/* ------------------------------------------------------------------ temps */
static long now_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000L + t.tv_nsec;
}
static void sleep_until(long abs_ns)
{
    struct timespec ts = { abs_ns / 1000000000L, abs_ns % 1000000000L };
    clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL);
}
static void busy_us(long us)                 /* charge de travail simulee : attente active */
{
    long end = now_ns() + us * 1000L;
    while (now_ns() < end) { }
}
static void try_rt(int prio)                 /* SCHED_FIFO si possible, sinon on continue */
{
    struct sched_param sp = { .sched_priority = prio };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) == 0) g_rt_ok = 1;
}

/* ------------------------------------------------------------------ modele IA */
static risk_model_t g_model;                 /* charge une fois, puis lecture seule */

static int risk_prio(double r) { return r >= SEUIL_CRIT ? 2 : r >= SEUIL_SURV ? 1 : 0; }

/* Trois profils de vols (valeurs BRUTES, ordre de risk_model.h). Seul time_remaining varie,
 * pour obtenir environ 22 %, 63 % et 87 % (les trois cas de l'enonce : 20 / 65 / 87 %).
 * Ordre d'arrivee dans la rafale : du MOINS au PLUS risque = pire cas pour FIFO. */
typedef struct { const char *name; double x[RISK_N_FEATURES]; } prof_t;
static const prof_t PROF[3] = {
    { "TU702", { 20, 35, 67, 450, 60, 10, 1, 0, 6 } },   /* ~22 % : faible       */
    { "TU703", { 20, 35, 60, 450, 60, 10, 1, 0, 6 } },   /* ~63 % : a surveiller */
    { "TU701", { 20, 35, 55, 450, 60, 10, 1, 0, 6 } },   /* ~87 % : critique     */
};
static int prof_of(int k, int n) { return n <= 3 ? k : (k * 3) / n; }

/* ------------------------------------------------------------------ evenements et files */
typedef struct {
    int round, fl, step;       /* rafale, vol, etape (0..2) ; step = -1 : demande d'IA */
    int prio;                  /* classe de priorite issue du risque (0..2)           */
    double risk;
    long t_burst;              /* instant de la rafale (origine du temps de reponse)  */
    long t_arrival;            /* instant d'arrivee dans la file courante             */
} ev_t;

typedef struct {
    ev_t buf[QCAP];
    int count;
    int by_prio;               /* 1 : service par priorite + vieillissement ; 0 : FIFO */
    long batch_ns;             /* fenetre de decision : on attend que la plus ancienne demande ait cet age */
    pthread_mutex_t m;
    pthread_cond_t c;
} q_t;

static atomic_int g_stop;
static atomic_int g_dropped;

static void q_init(q_t *q, int by_prio, long batch_ns)
{
    memset(q, 0, sizeof *q);
    q->by_prio = by_prio;
    q->batch_ns = batch_ns;
    pthread_mutex_init(&q->m, NULL);
    pthread_cond_init(&q->c, NULL);
}
static void q_push(q_t *q, ev_t e)
{
    pthread_mutex_lock(&q->m);
    if (q->count == QCAP) atomic_fetch_add(&g_dropped, 1);
    else {
        e.t_arrival = now_ns();
        q->buf[q->count++] = e;               /* le tableau reste ordonne par arrivee (FIFO) */
        pthread_cond_signal(&q->c);
    }
    pthread_mutex_unlock(&q->m);
}
/* Rang de service : vieillie -> 3 (devant tout le monde) ; sinon priorite IA 0..2. */
static int q_rank(const q_t *q, const ev_t *e, long now)
{
    if (g_aging_ns > 0 && now - e->t_arrival >= g_aging_ns) return 3;
    (void)q;
    return e->prio;
}
static int q_pop(q_t *q, ev_t *e)
{
    pthread_mutex_lock(&q->m);
    while (q->count == 0 && !atomic_load(&g_stop)) pthread_cond_wait(&q->c, &q->m);
    if (q->count == 0) { pthread_mutex_unlock(&q->m); return 0; }
    /* Fenetre de decision (identique en FIFO et en IA, donc comparaison equitable) : T4 laisse a T3
     * le temps de classer toute la rafale avant de choisir. T4 est le seul consommateur de sa file. */
    while (q->batch_ns > 0) {
        long wait = q->buf[0].t_arrival + q->batch_ns - now_ns();
        if (wait <= 0) break;
        pthread_mutex_unlock(&q->m);
        struct timespec ts = { 0, wait };
        nanosleep(&ts, NULL);
        pthread_mutex_lock(&q->m);
    }
    int best = 0;
    if (q->by_prio) {
        long t = now_ns();
        for (int k = 1; k < q->count; k++)    /* > strict : a rang egal, le plus ancien gagne */
            if (q_rank(q, &q->buf[k], t) > q_rank(q, &q->buf[best], t)) best = k;
    }
    *e = q->buf[best];
    memmove(&q->buf[best], &q->buf[best + 1], (size_t)(q->count - best - 1) * sizeof(ev_t));
    q->count--;
    pthread_mutex_unlock(&q->m);
    return 1;
}
static void q_wake(q_t *q)
{
    pthread_mutex_lock(&q->m);
    pthread_cond_broadcast(&q->c);
    pthread_mutex_unlock(&q->m);
}

static q_t q_T3, q_T4, q_gate;

/* ------------------------------------------------------------------ enregistrements */
typedef struct {
    long t_burst, t_done;
    int steps_done, prio;
    double risk;
    long wait_max;                            /* attente max dans q_T4 (ns) */
} flrec_t;
static flrec_t rec[MAXR][MAXN];

typedef struct { int round, fl, step; long start, end, wait; } steprec_t;
static steprec_t strace[MAXR * MAXN * NSTEPS];
static int n_strace;                          /* ecrit par T4 seul */

static struct { int n; double sum_us, max_us; } inf_st;              /* T3 seul */
static struct { int n, miss; double sum_ms, max_ms; } gate_st;       /* T_gate seul */
static int g_N, g_rounds_done;

/* ------------------------------------------------------------------ threads */
static void *thread_T3(void *a)
{
    (void)a; try_rt(75);      /* T3 dure quelques us : il passe avant T4 pour classer toute la rafale */
    ev_t e;
    while (q_pop(&q_T3, &e)) {
        const prof_t *p = &PROF[prof_of(e.fl, g_N)];
        long t0 = now_ns();
        double r = risk_model_predict(&g_model, p->x);          /* inference IA */
        double us = (now_ns() - t0) / 1e3;
        inf_st.n++; inf_st.sum_us += us; if (us > inf_st.max_us) inf_st.max_us = us;

        flrec_t *fr = &rec[e.round][e.fl];
        fr->risk = r; fr->prio = risk_prio(r);
        for (int s = 0; s < NSTEPS; s++) {                      /* le risque fixe la priorite des 3 etapes */
            ev_t o = { .round = e.round, .fl = e.fl, .step = s, .prio = fr->prio, .risk = r, .t_burst = e.t_burst };
            q_push(&q_T4, o);
        }
    }
    return NULL;
}

static void *thread_T4(void *a)
{
    (void)a; try_rt(70);
    ev_t e;
    while (q_pop(&q_T4, &e)) {
        long start = now_ns();
        busy_us(STEP_US[e.step]);
        long end = now_ns();
        flrec_t *fr = &rec[e.round][e.fl];
        long w = start - e.t_arrival;
        if (w > fr->wait_max) fr->wait_max = w;
        if (++fr->steps_done == NSTEPS) fr->t_done = end;
        if (n_strace < (int)(sizeof strace / sizeof strace[0]))
            strace[n_strace++] = (steprec_t){ e.round, e.fl, e.step, start, end, w };
    }
    return NULL;
}

static void *thread_gate(void *a)
{
    (void)a; try_rt(80);
    ev_t e;
    while (q_pop(&q_gate, &e)) {
        busy_us(GATE_C_US);
        double r = (now_ns() - e.t_arrival) / 1e6;
        gate_st.n++; gate_st.sum_ms += r; if (r > gate_st.max_ms) gate_st.max_ms = r;
        if (r > D_GATE_MS) gate_st.miss++;
    }
    return NULL;
}

/* ------------------------------------------------------------------ une experience */
typedef struct {
    int n, cnt[3], miss[3];
    double sum[3], max[3];                    /* temps de reponse (ms) par classe de risque */
    double wait_max_ms;
    int gate_miss; double gate_max;
    double inf_mean, inf_max;
    int dropped;
} result_t;

static void run_exp(int ai, int N, int rounds, int period_ms, result_t *out)
{
    atomic_store(&g_stop, 0); atomic_store(&g_dropped, 0);
    q_init(&q_T3, 0, 0); q_init(&q_T4, ai, BATCH_US * 1000L); q_init(&q_gate, 0, 0);
    memset(rec, 0, sizeof rec); memset(&inf_st, 0, sizeof inf_st); memset(&gate_st, 0, sizeof gate_st);
    n_strace = 0; g_N = N; g_rounds_done = rounds;

    pthread_t t3, t4, tg;
    pthread_create(&t3, NULL, thread_T3, NULL);
    pthread_create(&t4, NULL, thread_T4, NULL);
    pthread_create(&tg, NULL, thread_gate, NULL);

    long T0 = now_ns();
    for (int r = 0; r < rounds; r++) {
        sleep_until(T0 + (long)(r + 1) * period_ms * 1000000L);
        long t = now_ns();
        ev_t g = { .round = r, .t_burst = t };
        q_push(&q_gate, g);                                     /* alerte porte (hors IA)    */
        for (int k = 0; k < N; k++) {                           /* rafale : N vols au meme instant */
            rec[r][k].t_burst = t;
            ev_t q = { .round = r, .fl = k, .step = -1, .t_burst = t };
            q_push(&q_T3, q);
        }
    }
    sleep_until(T0 + (long)(rounds + 1) * period_ms * 1000000L);  /* laisse tout se terminer */
    atomic_store(&g_stop, 1);
    q_wake(&q_T3); q_wake(&q_T4); q_wake(&q_gate);
    pthread_join(t3, NULL); pthread_join(t4, NULL); pthread_join(tg, NULL);

    memset(out, 0, sizeof *out);
    out->n = N;
    for (int r = 0; r < rounds; r++)
        for (int k = 0; k < N; k++) {
            flrec_t *f = &rec[r][k];
            int c = f->prio;
            double R = f->steps_done == NSTEPS ? (f->t_done - f->t_burst) / 1e6 : 1e9;   /* non termine = rate */
            out->cnt[c]++; out->sum[c] += R;
            if (R > out->max[c]) out->max[c] = R;
            if (R > D_T4_MS) out->miss[c]++;
            if (f->wait_max / 1e6 > out->wait_max_ms) out->wait_max_ms = f->wait_max / 1e6;
        }
    out->gate_miss = gate_st.miss; out->gate_max = gate_st.max_ms;
    out->inf_mean = inf_st.n ? inf_st.sum_us / inf_st.n : 0; out->inf_max = inf_st.max_us;
    out->dropped = atomic_load(&g_dropped);
}

/* ------------------------------------------------------------------ affichage */
static void print_row(const char *pol, const result_t *r, FILE *csv)
{
    char b[3][40];
    for (int c = 2; c >= 0; c--) {
        if (r->cnt[c]) snprintf(b[c], sizeof b[c], "%6.1f / %6.1f  (%2d/%2d)", r->sum[c] / r->cnt[c], r->max[c], r->miss[c], r->cnt[c]);
        else snprintf(b[c], sizeof b[c], "%-26s", "-");
    }
    printf("%3d | %-4s | %-26s | %-26s | %-26s | %4.1f | %3d\n", r->n, pol, b[2], b[1], b[0], r->wait_max_ms, r->gate_miss);
    if (csv)
        for (int c = 0; c < 3; c++)
            fprintf(csv, "%d,%s,%d,%d,%.3f,%.3f,%d,%.3f,%d\n", r->n, pol, c, r->cnt[c],
                    r->cnt[c] ? r->sum[c] / r->cnt[c] : 0.0, r->max[c], r->miss[c], r->wait_max_ms, r->gate_miss);
}

static void experiment_demo(int ai)
{
    result_t res;
    run_exp(ai, 3, 1, 200, &res);
    printf("\n--- Chronologie de la rafale (3 vols simultanes) : %s ---\n", ai ? "PRIORITE IA" : "FIFO (reference)");
    long t0 = rec[0][0].t_burst;
    for (int i = 0; i < n_strace; i++) {
        const steprec_t *s = &strace[i];
        printf("[%6.3f -> %6.3f ms] T4  %s : %-15s (risque %2.0f %%, prio %d, attente %6.3f ms)\n",
               (s->start - t0) / 1e6, (s->end - t0) / 1e6, PROF[s->fl].name, STEP_NAME[s->step],
               100 * rec[0][s->fl].risk, rec[0][s->fl].prio, s->wait / 1e6);
    }
    printf("\n  vol    risque  prio  decision complete apres  deadline %d ms\n", D_T4_MS);
    for (int k = 0; k < 3; k++) {
        const flrec_t *f = &rec[0][k];
        double R = (f->t_done - f->t_burst) / 1e6;
        printf("  %s  %5.1f %%   %d    %8.3f ms              %s\n", PROF[k].name, 100 * f->risk, f->prio, R, R <= D_T4_MS ? "respectee" : "MANQUEE");
    }
    printf("  T_gate : reponse %.3f ms (D = %d ms) | inference IA : moy %.2f us, max %.2f us\n",
           res.gate_max, D_GATE_MS, res.inf_mean, res.inf_max);

    FILE *csv = fopen(ai ? "demo_ia.csv" : "demo_fifo.csv", "w");
    if (csv) {
        fprintf(csv, "vol,etape,start_ms,end_ms,attente_ms,risque,prio\n");
        for (int i = 0; i < n_strace; i++) {
            const steprec_t *s = &strace[i];
            fprintf(csv, "%s,%s,%.3f,%.3f,%.3f,%.4f,%d\n", PROF[s->fl].name, STEP_NAME[s->step], (s->start - t0) / 1e6,
                    (s->end - t0) / 1e6, s->wait / 1e6, rec[0][s->fl].risk, rec[0][s->fl].prio);
        }
        fclose(csv);
    }
}

static void experiment_load(int rounds)
{
    static const int NS[] = { 3, 12, 24, 36, 48 };
    printf("\n=== Etude de charge : rafales de N vols simultanes, %d rafales par point ===\n", rounds);
    printf("Demande de T4 par vol : %.1f ms, donc N=12 : 30 ms, N=36 : 90 ms, N=48 : 120 ms (> D = %d ms : surcharge).\n",
           (STEP_US[0] + STEP_US[1] + STEP_US[2]) / 1e3, D_T4_MS);
    printf("Colonnes par classe : R moyen / R max en ms (deadlines manquees / vols). Vieillissement : %ld ms.\n\n", g_aging_ns / 1000000L);
    printf("  N | pol  | CRITIQUE (risque>=70%%)     | A SURVEILLER (50-70%%)      | FAIBLE (<50%%)             | Wmax | Tgate\n");
    printf("----+------+----------------------------+----------------------------+----------------------------+------+------\n");
    FILE *csv = fopen("results_load.csv", "w");
    if (csv) fprintf(csv, "N,politique,classe,nb_vols,R_moy_ms,R_max_ms,deadlines_manquees,attente_max_T4_ms,tgate_manquees\n");
    for (size_t i = 0; i < sizeof NS / sizeof NS[0]; i++) {
        for (int ai = 0; ai <= 1; ai++) {
            result_t r;
            run_exp(ai, NS[i], rounds, 300, &r);
            print_row(ai ? "IA" : "FIFO", &r, csv);
        }
        printf("----+------+----------------------------+----------------------------+----------------------------+------+------\n");
    }
    if (csv) { fclose(csv); printf("Resultats ecrits dans results_load.csv\n"); }
}

int main(int argc, char **argv)
{
    const char *mode = "all", *model = "model_lr.txt";
    int rounds = 10;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "demo") || !strcmp(argv[i], "load") || !strcmp(argv[i], "all")) mode = argv[i];
        else if (!strcmp(argv[i], "--model") && i + 1 < argc) model = argv[++i];
        else if (!strcmp(argv[i], "--aging") && i + 1 < argc) g_aging_ns = atol(argv[++i]) * 1000000L;
        else if (!strcmp(argv[i], "--rounds") && i + 1 < argc) { rounds = atoi(argv[++i]); if (rounds > MAXR) rounds = MAXR; if (rounds < 1) rounds = 1; }
        else { fprintf(stderr, "usage: %s [demo|load|all] [--model f] [--aging ms] [--rounds n]\n", argv[0]); return 1; }
    }
    try_rt(90);                                   /* GEN (programme principal) : le plus prioritaire */
    if (risk_model_load(&g_model, model) != 0) { fprintf(stderr, "Erreur : modele %s introuvable\n", model); return 1; }

    printf("=== AI SMART AIRPORT - Milestone 6 : ordonnancement intelligent base sur l'IA ===\n");
    printf("Modele : %s | seuils : critique >= %.0f %%, a surveiller >= %.0f %% | vieillissement : %ld ms | coeurs : %ld\n",
           model, 100 * SEUIL_CRIT, 100 * SEUIL_SURV, g_aging_ns / 1000000L, sysconf(_SC_NPROCESSORS_ONLN));

    if (!strcmp(mode, "demo") || !strcmp(mode, "all")) {
        experiment_demo(0);
        experiment_demo(1);
    }
    if (!strcmp(mode, "load") || !strcmp(mode, "all")) experiment_load(rounds);
    printf("\nOrdonnancement temps reel SCHED_FIFO : %s\n", g_rt_ok ? "actif" : "inactif (lancer avec sudo pour l'activer)");
    return 0;
}
