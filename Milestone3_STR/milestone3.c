/*
 * milestone3.c - Milestone 3 : tâches temps réel et threads POSIX (étapes 1 + 2 + 3)
 *
 * Threads (un par tâche) :
 *   GEN     générateur d'événements (simule l'extérieur, n'est pas une tâche TR)
 *   T1      PERIODIQUE  T=100 ms D=100 ms  surveillance des vols      (détecte les retards)
 *   T2      PERIODIQUE  T=500 ms D=500 ms  surveillance des files     (détecte la file de sécurité)
 *   T_gate  SPORADIQUE            D= 50 ms  alerte porte indisponible
 *   T3      SPORADIQUE            D=200 ms  prédiction du risque (IA)
 *   T4      SPORADIQUE            D=100 ms  décision et allocation de porte
 *
 * Flux des événements :
 *   GEN --retard--> [boîte T1] --T1 (polling 100 ms)--> T3 --risque--> T4
 *   GEN --file sécurité (capteur)--> T2 (polling 500 ms)--> T3 --risque--> T4
 *   GEN --porte indisponible--> T_gate --> T4
 *
 * Mesures : pour chaque job -> release, start, end, C = end-start, R = end-release.
 *   Périodique : release = instant théorique de réveil.
 *   Sporadique : release = instant d'arrivée de l'événement dans la file de la tâche.
 *
 * ETAPE 3 : T3 appelle le VRAI modèle du milestone 2 (risk_model_predict, régression logistique).
 *   - risk_model_load() est appelé UNE SEULE FOIS dans main(), avant la création des threads.
 *   - le modèle est en lecture seule après chargement : pas de mutex autour de l'inférence.
 *   - le temps d'inférence est mesuré à chaque appel (base du WCET de T3).
 *
 * NOTE : les charges de travail (do_work) de T1, T2, T_gate, T4 restent SIMULÉES pour donner
 *        à ces tâches un C réaliste. Celle de T3 ne l'est plus : son C est mesuré.
 *
 * Compilation :  gcc -O2 -Wall -Wextra -pthread -o milestone3 milestone3.c risk_model.c -lm
 *            ou  make
 * Exécution   :  ./milestone3 [model_lr.txt]   (écrit aussi milestone3_jobs.csv)
 */
#define _GNU_SOURCE
#include <math.h>
#include <pthread.h>
#include <sched.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "risk_model.h"

#define RUN_MS   4000          /* durée totale de la simulation */
#define QCAP     64            /* capacité des files d'événements */
#define LOGCAP   4096
#define TRACECAP 512

/* ====================== temps ====================== */

static long T0;                /* origine des temps (ns, CLOCK_MONOTONIC) */

static long now_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000L + t.tv_nsec;
}
static long rel_ns(void) { return now_ns() - T0; }   /* temps relatif à T0 */

/* Attend jusqu'à l'instant relatif 'rel' (absolu côté horloge : pas de dérive) */
static void sleep_until_rel(long rel)
{
    long abs_ns = T0 + rel;
    struct timespec ts = { abs_ns / 1000000000L, abs_ns % 1000000000L };
    clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL);
}

/* Charge de calcul simulée (~1 ms pour 300000 itérations sur une machine courante) */
static void do_work(long iterations)
{
    volatile double acc = 0.0;
    for (long i = 1; i <= iterations; i++)
        acc += sqrt((double)i);
}

/* ====================== tâches et statistiques ====================== */

enum { TASK_T1, TASK_T2, TASK_GATE, TASK_T3, TASK_T4, NTASKS };

static const char *TASK_NAME[NTASKS]          = { "T1", "T2", "T_gate", "T3", "T4" };
static const char *TASK_TYPE[NTASKS]          = { "periodique", "periodique", "sporadique", "sporadique", "sporadique" };
static const long  TASK_PERIOD_NS[NTASKS]     = { 100000000L, 500000000L, 0, 0, 0 };
static const long  TASK_DEADLINE_NS[NTASKS]   = { 100000000L, 500000000L, 50000000L, 200000000L, 100000000L };
static const char *TASK_CRIT[NTASKS]          = { "haute", "moyenne", "critique", "moyenne", "haute" };

typedef struct {
    int n, miss;
    double c_sum, c_max, r_max;
} task_stats_t;
static task_stats_t stats[NTASKS];     /* un seul écrivain par tâche : pas de verrou */

typedef struct { int task; long release, start, end; int cpu; } job_rec_t;
static job_rec_t job_log[LOGCAP];
static int n_log;
static pthread_mutex_t log_mx = PTHREAD_MUTEX_INITIALIZER;

static void record_job(int task, long release, long start, long end)
{
    task_stats_t *s = &stats[task];
    double c = (double)(end - start) / 1e6, r = (double)(end - release) / 1e6;
    s->n++;
    s->c_sum += c;
    if (c > s->c_max) s->c_max = c;
    if (r > s->r_max) s->r_max = r;
    if (end - release > TASK_DEADLINE_NS[task]) s->miss++;

    int cpu = sched_getcpu();
    pthread_mutex_lock(&log_mx);
    if (n_log < LOGCAP)
        job_log[n_log++] = (job_rec_t){ task, release, start, end, cpu };
    pthread_mutex_unlock(&log_mx);
}

/* ====================== trace chronologique ====================== */

typedef struct { long t_start, t_end; char who[10]; char msg[110]; } trace_t;
static trace_t trace_buf[TRACECAP];
static int n_trace;
static pthread_mutex_t trace_mx = PTHREAD_MUTEX_INITIALIZER;

static void trace_add(const char *who, long ts, long te, const char *msg)
{
    pthread_mutex_lock(&trace_mx);
    if (n_trace < TRACECAP) {
        trace_t *t = &trace_buf[n_trace++];
        t->t_start = ts;
        t->t_end = te;
        snprintf(t->who, sizeof t->who, "%s", who);
        snprintf(t->msg, sizeof t->msg, "%s", msg);
    }
    pthread_mutex_unlock(&trace_mx);
}

static __thread char t_msg[110];   /* message laissé par un job pour la trace */

/* ====================== événements et files ====================== */

typedef enum { EV_FLIGHT_DELAY, EV_GATE_UNAVAILABLE, EV_SECURITY_QUEUE, EV_RISK, EV_GATE_LOST, EV_GATE_CHANGED } ev_type_t;

typedef struct {
    ev_type_t type;
    char flight[8];
    int value;          /* retard (min), index de porte, taille de file... */
    double risk;
    int prio;           /* priorité IA : 0 normal, 1 a surveiller, 2 critique */
    long t_origin;      /* instant de l'événement initial (conservé tout au long de la chaîne) */
    long t_arrival;     /* instant d'arrivée dans la file courante */
} event_t;

typedef struct {
    event_t buf[QCAP];
    int head, tail, count;
    int by_prio;        /* 1 : evq_pop sert d'abord la priorité la plus haute (puis FIFO) */
    pthread_mutex_t m;
    pthread_cond_t c;
} evq_t;

static atomic_int g_stop;
static atomic_int g_dropped;

/* Rang de service dans q_T4 : d'abord la priorité (0..2), puis, à priorité égale,
 * la perte de porte passe avant une alerte de risque (elle change les entrées du modèle IA). */
static int ev_rank(const event_t *e) { return 2 * e->prio + (e->type == EV_GATE_LOST); }

static void evq_init(evq_t *q)
{
    memset(q, 0, sizeof *q);
    pthread_mutex_init(&q->m, NULL);
    pthread_cond_init(&q->c, NULL);
}

static void evq_push(evq_t *q, event_t e)
{
    pthread_mutex_lock(&q->m);
    if (q->count == QCAP) {
        atomic_fetch_add(&g_dropped, 1);
    } else {
        e.t_arrival = rel_ns();
        q->buf[q->tail] = e;
        q->tail = (q->tail + 1) % QCAP;
        q->count++;
        pthread_cond_signal(&q->c);
    }
    pthread_mutex_unlock(&q->m);
}

/* Bloquant : attend un événement. Retourne 0 quand on arrête et que la file est vide. */
static int evq_pop(evq_t *q, event_t *e)
{
    pthread_mutex_lock(&q->m);
    while (q->count == 0 && !atomic_load(&g_stop))
        pthread_cond_wait(&q->c, &q->m);
    if (q->count == 0) {
        pthread_mutex_unlock(&q->m);
        return 0;
    }
    int best = 0;                               /* offset dans la file (0 = plus ancien) */
    if (q->by_prio)
        for (int k = 1; k < q->count; k++)      /* > strict : à rang égal, le plus ancien gagne */
            if (ev_rank(&q->buf[(q->head + k) % QCAP]) > ev_rank(&q->buf[(q->head + best) % QCAP]))
                best = k;
    *e = q->buf[(q->head + best) % QCAP];
    for (int k = best; k > 0; k--)              /* comble le trou en gardant l'ordre FIFO des autres */
        q->buf[(q->head + k) % QCAP] = q->buf[(q->head + k - 1) % QCAP];
    q->head = (q->head + 1) % QCAP;
    q->count--;
    pthread_mutex_unlock(&q->m);
    return 1;
}

/* Non bloquant (utilisé par T1 qui scrute sa boîte à chaque période). */
static int evq_try_pop(evq_t *q, event_t *e)
{
    int ok = 0;
    pthread_mutex_lock(&q->m);
    if (q->count > 0) {
        *e = q->buf[q->head];
        q->head = (q->head + 1) % QCAP;
        q->count--;
        ok = 1;
    }
    pthread_mutex_unlock(&q->m);
    return ok;
}

static void evq_wake_all(evq_t *q)
{
    pthread_mutex_lock(&q->m);
    pthread_cond_broadcast(&q->c);
    pthread_mutex_unlock(&q->m);
}

static evq_t q_inbox;   /* retards reçus, lus par T1   */
static evq_t q_gate;    /* alertes porte, pour T_gate  */
static evq_t q_T3;      /* demandes de prédiction      */
static evq_t q_T4;      /* demandes de décision        */

/* ====================== état partagé de l'aéroport ====================== */

static const char *GATE_NAME[3] = { "G12", "G15", "G18" };
/* distance (m) entre la porte d'arrivée et la porte de correspondance, selon la porte affectée */
static const int GATE_DIST[3] = { 450, 600, 750 };

typedef struct {
    /* variables du modèle IA (milestone 2) */
    int delay, n_connecting, time_remaining, gate_distance;
    int security_queue, security_rate, buses, gate_changed;
    /* portes : 0 libre, 1 occupée, 2 indisponible */
    int gate_status[3];
    int cur_gate;
    double last_risk;   /* dernier risque IA calculé par T3 */
    long sec_origin;    /* instant du dernier changement de la file */
} airport_t;

static airport_t ap = {
    /* time_remaining = 70 : a 35 (minimum du jeu de donnees) le modele sature a ~100 % des le 1er evenement */
    .delay = 0, .n_connecting = 35, .time_remaining = 70, .gate_distance = 450,
    .security_queue = 30, .security_rate = 10, .buses = 1, .gate_changed = 0,
    .gate_status = { 1, 0, 0 }, .cur_gate = 0, .last_risk = 0.0, .sec_origin = 0
};
static pthread_mutex_t ap_mx = PTHREAD_MUTEX_INITIALIZER;   /* protège 'ap' */

/* ====================== modèle IA (milestone 2) ====================== */

static risk_model_t g_model;        /* chargé dans main(), puis LECTURE SEULE */

/* Statistiques d'inférence : un seul écrivain (T3), donc pas de verrou. */
static struct { int n; double sum_us, max_us; } inf_stats;

/* Seuils de risque -> priorité (mêmes seuils que la décision de T4). */
static int risk_prio(double r) { return r >= 0.7 ? 2 : r >= 0.5 ? 1 : 0; }
static int g_ai_prio = 1;           /* 0 = T4 en FIFO pur (référence), 1 = priorité pilotée par l'IA */

/* Construit le vecteur d'entrée du modèle (valeurs BRUTES, ordre de l'enum de risk_model.h)
 * à partir d'une copie cohérente de l'état de l'aéroport.
 * estimated_transfer : le jeu de données ne fournit pas de formule exacte (variable bruitée) ;
 * on utilise une approximation marche ~75 m/min + 1 min si la porte a changé
 * (ex. 450 m -> 6 min, proche de l'exemple 7 min du milestone 2). */
static void build_features(const airport_t *s, double x[RISK_N_FEATURES])
{
    x[RISK_DELAY]               = s->delay;
    x[RISK_N_CONNECTING]        = s->n_connecting;
    x[RISK_TIME_REMAINING]      = s->time_remaining;
    x[RISK_GATE_DISTANCE]       = s->gate_distance;
    x[RISK_SECURITY_QUEUE]      = s->security_queue;
    x[RISK_SECURITY_RATE]       = s->security_rate;
    x[RISK_BUSES_AVAILABLE]     = s->buses;
    x[RISK_GATE_CHANGED]        = s->gate_changed;
    x[RISK_ESTIMATED_TRANSFER]  = s->gate_distance / 75.0 + (s->gate_changed ? 1.0 : 0.0);
}

/* ====================== boucles génériques de tâches ====================== */

typedef void (*job_fn)(void);
typedef void (*handler_fn)(const event_t *);

static void periodic_loop(int task, long period_ns, job_fn job)
{
    long next = rel_ns();                      /* première libération : maintenant */
    while (!atomic_load(&g_stop)) {
        sleep_until_rel(next);
        if (atomic_load(&g_stop)) break;
        t_msg[0] = '\0';
        long start = rel_ns();
        job();
        long end = rel_ns();
        record_job(task, next, start, end);
        if (t_msg[0]) trace_add(TASK_NAME[task], start, end, t_msg);
        next += period_ns;
    }
}

/* Résultats bout-en-bout (événement initial -> décision), écrits seulement par T4 */
typedef struct { char label[110]; long origin, e2e; } e2e_t;
static e2e_t e2e_log[128];
static int n_e2e;

static void sporadic_loop(int task, evq_t *q, handler_fn handler)
{
    event_t e;
    while (evq_pop(q, &e)) {
        t_msg[0] = '\0';
        long start = rel_ns();
        handler(&e);
        long end = rel_ns();
        record_job(task, e.t_arrival, start, end);
        if (t_msg[0]) trace_add(TASK_NAME[task], start, end, t_msg);
        if (task == TASK_T4 && n_e2e < 128) {
            snprintf(e2e_log[n_e2e].label, sizeof e2e_log[0].label, "%s", t_msg);
            e2e_log[n_e2e].origin = e.t_origin;
            e2e_log[n_e2e].e2e = end - e.t_origin;
            n_e2e++;
        }
    }
}

/* ====================== les tâches ====================== */

/* T1 : surveillance des vols (périodique, 100 ms). Détecte les retards reçus et lance T3. */
static void job_T1(void)
{
    do_work(300000);
    event_t e;
    while (evq_try_pop(&q_inbox, &e)) {
        pthread_mutex_lock(&ap_mx);
        ap.delay = e.value;
        pthread_mutex_unlock(&ap_mx);

        event_t out = e;
        out.type = EV_FLIGHT_DELAY;
        evq_push(&q_T3, out);
        snprintf(t_msg, sizeof t_msg, "detecte retard %s = %d min -> T3", e.flight, e.value);
    }
}

/* T2 : surveillance des files de sécurité (périodique, 500 ms). */
static int last_sec_seen = 30;      /* utilisé uniquement par T2 */
static void job_T2(void)
{
    do_work(600000);
    pthread_mutex_lock(&ap_mx);
    int q = ap.security_queue;
    long org = ap.sec_origin;
    pthread_mutex_unlock(&ap_mx);

    if (abs(q - last_sec_seen) >= 10) {
        last_sec_seen = q;
        event_t e = { .type = EV_SECURITY_QUEUE, .value = q, .t_origin = org };
        snprintf(e.flight, sizeof e.flight, "TU701");
        evq_push(&q_T3, e);
        snprintf(t_msg, sizeof t_msg, "file de securite = %d personnes -> T3", q);
    }
}

/* Criticité PROPRE à l'alerte porte (règle déterministe, indépendante de l'IA) :
 *   2 : la porte perdue est celle affectée au vol  -> réaffectation obligatoire
 *   1 : une porte libre disparaît                  -> capacité réduite, à surveiller
 *   0 : porte déjà occupée par un autre vol / déjà indisponible */
static int gate_prio(int is_current_gate, int was_free) { return is_current_gate ? 2 : was_free ? 1 : 0; }

/* T_gate : alerte porte (sporadique, D = 50 ms). */
static void handle_gate(const event_t *e)
{
    pthread_mutex_lock(&ap_mx);
    int was_free = (ap.gate_status[e->value] == 0);
    int is_cur   = (e->value == ap.cur_gate);
    ap.gate_status[e->value] = 2;               /* indisponible */
    double risk_ctx = ap.last_risk;             /* contexte transmis à T4, PAS utilisé pour la priorité */
    pthread_mutex_unlock(&ap_mx);
    do_work(100000);

    event_t out = { .type = EV_GATE_LOST, .risk = risk_ctx, .prio = gate_prio(is_cur, was_free),
                    .value = e->value, .t_origin = e->t_origin };
    snprintf(out.flight, sizeof out.flight, "%s", e->flight);
    evq_push(&q_T4, out);
    snprintf(t_msg, sizeof t_msg, "porte %s indisponible -> T4", GATE_NAME[e->value]);
}

/* T3 : prédiction IA (sporadique, D = 200 ms). Appelle risk_model_predict() du milestone 2. */
static void handle_T3(const event_t *e)
{
    pthread_mutex_lock(&ap_mx);
    airport_t snap = ap;                        /* copie cohérente de l'état */
    pthread_mutex_unlock(&ap_mx);

    double x[RISK_N_FEATURES];
    build_features(&snap, x);

    long ti0 = now_ns();
    double p = risk_model_predict(&g_model, x); /* IA : thread-safe, temps constant */
    long ti1 = now_ns();
    double us = (double)(ti1 - ti0) / 1e3;
    inf_stats.n++;
    inf_stats.sum_us += us;
    if (us > inf_stats.max_us) inf_stats.max_us = us;

    pthread_mutex_lock(&ap_mx);
    ap.last_risk = p;                           /* mémorisé pour les décisions suivantes */
    pthread_mutex_unlock(&ap_mx);

    event_t out = { .type = EV_RISK, .risk = p, .prio = risk_prio(p), .value = e->value, .t_origin = e->t_origin };
    snprintf(out.flight, sizeof out.flight, "%s", e->flight);
    evq_push(&q_T4, out);
    snprintf(t_msg, sizeof t_msg, "risque IA %s = %.1f %% (retard=%d, file=%d, dist=%d m, inf=%.1f us) -> T4",
             e->flight, 100.0 * p, snap.delay, snap.security_queue, snap.gate_distance, us);
}

/* T4 : décision et allocation (sporadique, D = 100 ms).
 * Priorité IA : (1) l'ordre de service de q_T4 dépend du risque (voir evq_pop, by_prio) ;
 *               (2) la DÉCISION elle-même dépend du risque (bus dédié, étiquette URGENT). */
static void handle_T4(const event_t *e)
{
    long wait_us = (rel_ns() - e->t_arrival) / 1000;    /* attente dans q_T4 : l'effet de la priorité */
    int reeval = 0;
    do_work(300000);
    if (e->type == EV_GATE_LOST) {
        pthread_mutex_lock(&ap_mx);
        if (e->value == ap.cur_gate) {
            int found = -1;
            for (int i = 0; i < 3 && found < 0; i++)
                if (ap.gate_status[i] == 0) found = i;
            if (found >= 0) {
                ap.gate_status[found] = 1;
                ap.cur_gate = found;
                ap.gate_distance = GATE_DIST[found];   /* nouvelle porte -> nouvelle distance */
                ap.gate_changed = 1;
                reeval = 1;                             /* la distance a changé : risque à recalculer */
                snprintf(t_msg, sizeof t_msg, "DECISION%s : %s perdue -> reaffectation %s (prio=%d, attente=%ld us)",
                         e->prio == 2 ? " URGENTE" : "", GATE_NAME[e->value], GATE_NAME[found], e->prio, wait_us);
            } else {
                snprintf(t_msg, sizeof t_msg, "DECISION : %s perdue -> AUCUNE porte libre",
                         GATE_NAME[e->value]);
            }
        } else {
            snprintf(t_msg, sizeof t_msg, "DECISION : %s indisponible, porte courante inchangee",
                     GATE_NAME[e->value]);
        }
        pthread_mutex_unlock(&ap_mx);
        if (reeval) {                                   /* hors section critique */
            event_t r = { .type = EV_GATE_CHANGED, .value = e->value, .t_origin = e->t_origin };
            snprintf(r.flight, sizeof r.flight, "%s", e->flight);
            evq_push(&q_T3, r);
        }
    } else if (e->type == EV_RISK) {
        const char *lvl = e->prio == 2 ? "CRITIQUE -> bus dedie reserve"
                        : e->prio == 1 ? "A SURVEILLER" : "normal";
        if (e->prio == 2) {                              /* action réellement déclenchée par l'IA */
            pthread_mutex_lock(&ap_mx);
            if (ap.buses < 3) ap.buses++;                /* renforce la correspondance critique */
            pthread_mutex_unlock(&ap_mx);
        }
        snprintf(t_msg, sizeof t_msg, "DECISION : risque %.0f %% -> %s (prio=%d, attente=%ld us)",
                 100.0 * e->risk, lvl, e->prio, wait_us);
    }
}

/* Points d'entrée des threads */
static void *thread_T1(void *a)    { (void)a; periodic_loop(TASK_T1, TASK_PERIOD_NS[TASK_T1], job_T1); return NULL; }
static void *thread_T2(void *a)    { (void)a; periodic_loop(TASK_T2, TASK_PERIOD_NS[TASK_T2], job_T2); return NULL; }
static void *thread_gate(void *a)  { (void)a; sporadic_loop(TASK_GATE, &q_gate, handle_gate); return NULL; }
static void *thread_T3(void *a)    { (void)a; sporadic_loop(TASK_T3, &q_T3, handle_T3); return NULL; }
static void *thread_T4(void *a)    { (void)a; sporadic_loop(TASK_T4, &q_T4, handle_T4); return NULL; }

/* ====================== générateur d'événements ====================== */

enum { SC_DELAY, SC_GATE, SC_QUEUE };
typedef struct { long t_ms; int kind; int value; } scenario_t;

/* Scénario inspiré de TU701 : trois événements espacés, puis une rafale quasi simultanée. */
static const scenario_t SCENARIO[] = {
    {  500, SC_DELAY, 20 },     /* retard de 20 min               */
    {  700, SC_GATE,  0  },     /* G12 devient indisponible       */
    {  900, SC_QUEUE, 120 },    /* file de sécurité : 120         */
    { 2000, SC_DELAY, 25 },     /* --- rafale : retard 25 min     */
    { 2000, SC_GATE,  1  },     /*     G15 indisponible           */
    { 2002, SC_QUEUE, 150 },    /*     file : 150                 */
};

static void *thread_gen(void *a)
{
    (void)a;
    for (size_t i = 0; i < sizeof SCENARIO / sizeof SCENARIO[0]; i++) {
        const scenario_t *s = &SCENARIO[i];
        sleep_until_rel(s->t_ms * 1000000L);
        long t = rel_ns();
        char msg[110];

        event_t e = { .value = s->value, .t_origin = t };
        snprintf(e.flight, sizeof e.flight, "TU701");

        switch (s->kind) {
        case SC_DELAY:
            e.type = EV_FLIGHT_DELAY;
            evq_push(&q_inbox, e);
            snprintf(msg, sizeof msg, "EVENEMENT : retard %s de %d min", e.flight, s->value);
            break;
        case SC_GATE:
            e.type = EV_GATE_UNAVAILABLE;
            evq_push(&q_gate, e);
            snprintf(msg, sizeof msg, "EVENEMENT : porte %s indisponible", GATE_NAME[s->value]);
            break;
        default:
            pthread_mutex_lock(&ap_mx);
            ap.security_queue = s->value;
            ap.sec_origin = t;
            pthread_mutex_unlock(&ap_mx);
            snprintf(msg, sizeof msg, "EVENEMENT : file de securite portee a %d", s->value);
            break;
        }
        trace_add("GEN", t, t, msg);
    }
    return NULL;
}

/* ====================== rapport ====================== */

static int cmp_trace(const void *a, const void *b)
{
    long x = ((const trace_t *)a)->t_start, y = ((const trace_t *)b)->t_start;
    return (x > y) - (x < y);
}

int main(int argc, char **argv)
{
    atomic_init(&g_stop, 0);
    atomic_init(&g_dropped, 0);
    evq_init(&q_inbox); evq_init(&q_gate); evq_init(&q_T3); evq_init(&q_T4);
    q_T4.by_prio = g_ai_prio;

    const char *model_path = argc > 1 ? argv[1] : "model_lr.txt";
    if (argc > 2 && strcmp(argv[2], "fifo") == 0) { g_ai_prio = 0; q_T4.by_prio = 0; }
    if (risk_model_load(&g_model, model_path) != 0) {      /* UNE FOIS, avant les threads */
        fprintf(stderr, "Erreur : impossible de charger le modele %s\n", model_path);
        return 1;
    }

    printf("=== Milestone 3 - etape 3 : 5 taches temps reel + generateur + modele IA ===\n");
    printf("Modele charge : %s (%d variables)\n", model_path, RISK_N_FEATURES);
    printf("Duree : %d ms | cœurs disponibles : %ld\n\n", RUN_MS, sysconf(_SC_NPROCESSORS_ONLN));

    T0 = now_ns();

    pthread_t th[6];
    int rc = 0;
    rc |= pthread_create(&th[0], NULL, thread_T1, NULL);
    rc |= pthread_create(&th[1], NULL, thread_T2, NULL);
    rc |= pthread_create(&th[2], NULL, thread_gate, NULL);
    rc |= pthread_create(&th[3], NULL, thread_T3, NULL);
    rc |= pthread_create(&th[4], NULL, thread_T4, NULL);
    rc |= pthread_create(&th[5], NULL, thread_gen, NULL);
    if (rc) { fprintf(stderr, "pthread_create a echoue\n"); return 1; }

    sleep_until_rel((long)RUN_MS * 1000000L);       /* la simulation tourne */

    atomic_store(&g_stop, 1);                       /* arrêt propre */
    evq_wake_all(&q_inbox); evq_wake_all(&q_gate); evq_wake_all(&q_T3); evq_wake_all(&q_T4);
    for (int i = 0; i < 6; i++) pthread_join(th[i], NULL);

    /* ---- 1. chronologie ---- */
    qsort(trace_buf, (size_t)n_trace, sizeof trace_buf[0], cmp_trace);
    printf("--- Chronologie des evenements et traitements ---\n");
    for (int i = 0; i < n_trace; i++)
        printf("[%8.3f -> %8.3f ms] %-7s %s\n", trace_buf[i].t_start / 1e6, trace_buf[i].t_end / 1e6,
               trace_buf[i].who, trace_buf[i].msg);

    /* ---- 2. statistiques par tâche ---- */
    printf("\n--- Mesures par tache ---\n");
    printf("%-7s %-11s %-9s %8s %8s %6s %9s %9s %9s %6s\n",
           "tache", "type", "criticite", "T(ms)", "D(ms)", "jobs", "C moy(ms)", "C max(ms)", "R max(ms)", "miss");
    double u_total = 0;
    int miss_total = 0;
    for (int i = 0; i < NTASKS; i++) {
        task_stats_t *s = &stats[i];
        char tbuf[16];
        if (TASK_PERIOD_NS[i]) snprintf(tbuf, sizeof tbuf, "%.0f", TASK_PERIOD_NS[i] / 1e6);
        else snprintf(tbuf, sizeof tbuf, "-");
        printf("%-7s %-11s %-9s %8s %8.0f %6d %9.3f %9.3f %9.3f %6d\n", TASK_NAME[i], TASK_TYPE[i], TASK_CRIT[i], tbuf,
               TASK_DEADLINE_NS[i] / 1e6, s->n, s->n ? s->c_sum / s->n : 0.0, s->c_max, s->r_max, s->miss);
        if (TASK_PERIOD_NS[i]) u_total += s->c_max / (TASK_PERIOD_NS[i] / 1e6);
        miss_total += s->miss;
    }
    printf("U des taches periodiques (somme C_max/T) = %.4f\n", u_total);
    printf("Inference IA (risk_model_predict) : %d appels | moy %.2f us | max %.2f us\n",
           inf_stats.n, inf_stats.n ? inf_stats.sum_us / inf_stats.n : 0.0, inf_stats.max_us);
    printf("Deadlines manquees au total : %d | evenements perdus : %d\n", miss_total, atomic_load(&g_dropped));

    /* ---- 3. temps événement -> décision ---- */
    printf("\n--- Temps entre l'evenement initial et la decision (T4) ---\n");
    for (int i = 0; i < n_e2e; i++)
        printf("origine %8.3f ms -> decision apres %8.3f ms | %s\n", e2e_log[i].origin / 1e6,
               e2e_log[i].e2e / 1e6, e2e_log[i].label);

    /* ---- 4. preuve de concurrence : jobs de tâches différentes qui se chevauchent ---- */
    int overlaps = 0, shown = 0;
    unsigned long long cpus[NTASKS] = { 0 };
    printf("\n--- Concurrence : executions qui se chevauchent dans le temps ---\n");
    for (int i = 0; i < n_log; i++) {
        if (job_log[i].cpu >= 0 && job_log[i].cpu < 64) cpus[job_log[i].task] |= 1ULL << job_log[i].cpu;
        for (int j = i + 1; j < n_log; j++) {
            const job_rec_t *a = &job_log[i], *b = &job_log[j];
            if (a->task != b->task && a->start < b->end && b->start < a->end) {
                overlaps++;
                if (shown < 6) {
                    printf("%-6s [%8.3f -> %8.3f] chevauche %-6s [%8.3f -> %8.3f]\n", TASK_NAME[a->task],
                           a->start / 1e6, a->end / 1e6, TASK_NAME[b->task], b->start / 1e6, b->end / 1e6);
                    shown++;
                }
            }
        }
    }
    printf("Nombre total de paires de jobs qui se chevauchent : %d\n", overlaps);
    printf("CPU utilises par tache :");
    for (int i = 0; i < NTASKS; i++) {
        printf("  %s={", TASK_NAME[i]);
        int first = 1;
        for (int c = 0; c < 64; c++)
            if (cpus[i] >> c & 1ULL) { printf(first ? "%d" : ",%d", c); first = 0; }
        printf("}");
    }
    printf("\n");

    /* ---- 5. état final ---- */
    printf("\n--- Etat final ---\n");
    printf("Porte courante : %s | retard : %d min | file de securite : %d\n",
           GATE_NAME[ap.cur_gate], ap.delay, ap.security_queue);

    /* ---- CSV ---- */
    FILE *csv = fopen("milestone3_jobs.csv", "w");
    if (csv) {
        fprintf(csv, "tache,release_ms,start_ms,end_ms,exec_ms,reponse_ms,deadline_ms,deadline_ok,cpu\n");
        for (int i = 0; i < n_log; i++) {
            const job_rec_t *j = &job_log[i];
            fprintf(csv, "%s,%.3f,%.3f,%.3f,%.3f,%.3f,%.0f,%d,%d\n", TASK_NAME[j->task], j->release / 1e6,
                    j->start / 1e6, j->end / 1e6, (j->end - j->start) / 1e6, (j->end - j->release) / 1e6,
                    TASK_DEADLINE_NS[j->task] / 1e6, (j->end - j->release) <= TASK_DEADLINE_NS[j->task], j->cpu);
        }
        fclose(csv);
        printf("Resultats detailles ecrits dans milestone3_jobs.csv\n");
    }
    return miss_total ? 2 : 0;
}
