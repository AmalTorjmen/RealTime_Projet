/*
 * milestone8.c - Milestone 8 : integration complete et scenarios de charge (AI SMART AIRPORT)
 *
 * Le systeme complet fonctionne de bout en bout : evenement -> traitement concurrent -> prediction IA ->
 * synchronisation -> ordonnancement -> communication -> decision. Il reunit les milestones precedents :
 *
 *   M2  modele IA (regression logistique, risk_model.c)            -> tache T3 (noeud B)
 *   M3  taches POSIX periodiques / sporadiques, parametres T, D, C   -> T1, T2, T_gate, T3, T4
 *   M4  moniteur GateManager (mutex a heritage de priorite + semaphore des portes), semaphore des bus,
 *       deux threads de reservation T4a / T4b (acces concurrents reels)
 *   M5  politique choisie : Deadline Monotonic -> priorites SCHED_FIFO calculees a partir des deadlines
 *   M6  ordonnancement intelligent : la file du noeud decisionnel est servie par classe de risque IA
 *       (>= 70 % -> 2, >= 50 % -> 1, sinon 0) + vieillissement 80 ms
 *   M7  4 noeuds (processus) sans memoire partagee, messages TCP horodates, coherence verifiee
 *
 * NOEUDS ET TACHES
 *   A  vols et ressources : GEN (evenements exterieurs), T1 (surveillance des vols, 100 ms),
 *      T_gate (alerte porte, D = 50 ms), T4a / T4b (reservation porte / bus), T_log (journal, differee)
 *   B  IA                 : T3 (prediction du risque de correspondance manquee, D = 200 ms)
 *   C  decision           : T4 (decision, D = 100 ms), file servie par risque IA + vieillissement
 *   D  passagers          : T2 (surveillance de la file de securite, 500 ms), T_pax (groupe de passagers)
 *
 * CHAINES (chaque message herite de l'echeance de la tache qui le recoit, cours ch. 9) :
 *   retard  : GEN -> T1 --FLIGHT_EVENT--> T3 --RISK--> T4 --GATE_REQ/BUS_REQ--> T4a/b --> T4 --DECISION--> A
 *                                                       \--PAX_REQ--> T_pax --PAX_DONE--> T4
 *   porte   : GEN -> T_gate --GATE_ALERT--> T4 (+ FLIGHT_EVENT vers T3 : la porte a change)
 *   file    : GEN --SENSOR--> D, T2 --QUEUE_ALERT--> T3 (reevaluation de tous les vols connus) --> T4
 *   Budget de bout en bout d'une decision = somme des deadlines des taches traversees (porte dans le message).
 *
 * Utilisation : voir README.md et DEMO.md
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <semaphore.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "risk_model.h"

/* ================================================================== parametres */
enum { NA = 0, NB, NC, ND, NNODES };
static const char  NODE_CH[NNODES]   = { 'A', 'B', 'C', 'D' };
static const char *NODE_NAME[NNODES] = { "A-vols", "B-IA", "C-decision", "D-passagers" };

#define MAGIC          0x38524941u  /* "AIR8" */
#define QCAP           8192         /* capacite d'une file de messages            */
#define MAXF           512          /* vols max                                    */
#define NGATES         40           /* portes G10 ... G49                          */
#define NBUS_MAX       16
#define SEUIL_CRIT     0.70         /* seuils du milestone 6                        */
#define SEUIL_SURV     0.50
#define AGING_NS       (80LL * 1000000LL)
#define SEM_WAIT_MS    80           /* attente bornee sur le semaphore des portes (M4) */
#define QUEUE_THRESH   100          /* T2 : seuil d'alerte de la file de securite  */
#define QUEUE_DELTA    20           /* T2 : variation qui justifie une nouvelle alerte */
#define QUEUE_BASE     60           /* file normale (profil du milestone 6)        */
#define RATE_BASE      10           /* debit de la securite (passagers / min)      */
#define GATE_SEARCH_US 1500         /* recherche d'une porte dans la base des portes, DANS la section critique */
#define SIM_START_S    (10 * 3600 + 5 * 60)   /* le scenario commence a 10:05:00 */
/* Phase des taches periodiques : premier reveil a une demi-periode du debut. Les evenements du scenario tombent
 * sur des minutes entieres ; sans decalage, leur ordre avec le reveil de T1 / T2 serait aleatoire d'une execution
 * a l'autre. Avec ce decalage, l'attente de detection vaut T/2 (cas moyen) et la demonstration est reproductible. */
#define T1_PHASE_NS    (50LL * 1000000LL)
#define T2_PHASE_NS    (250LL * 1000000LL)

/* ================================================================== taches (tableau 1.21 du rapport) */
enum { TK_GEN, TK_RX, TK_GATE, TK_T1, TK_T4, TK_T4A, TK_T4B, TK_PAX, TK_T3, TK_T2, TK_LOG, NTASK };
typedef struct {
    const char *name, *role, *type, *crit;
    int node;              /* noeud d'execution (-1 : tous les noeuds) */
    double T_ms, D_ms, C_ms;  /* periode ou MIT, deadline, temps d'execution simule */
    int tb;                /* depart a deadline egale (M5 : T1 avant T4)          */
} task_t;
static const task_t TASK[NTASK] = {
    [TK_GEN]  = { "GEN",    "evenements exterieurs (simulateur)",       "-",           "-",        NA, 0,   0,   0,   0 },
    [TK_RX]   = { "RX",     "reception des messages (1 par lien)",      "sporadique",  "-",        -1, 0,   0,   0,   0 },
    [TK_GATE] = { "T_gate", "alerte porte indisponible",                "sporadique",  "critique", NA, 50,  50,  0.5, 0 },
    [TK_T1]   = { "T1",     "surveillance des vols",                    "periodique",  "haute",    NA, 100, 100, 1.0, 0 },
    [TK_T4]   = { "T4",     "decision (ordonnanceur intelligent)",      "sporadique",  "haute",    NC, 100, 100, 1.0, 1 },
    [TK_T4A]  = { "T4a",    "reservation porte / bus (GateManager)",    "sporadique",  "haute",    NA, 100, 100, 2.0, 1 },
    [TK_T4B]  = { "T4b",    "reservation porte / bus (GateManager)",    "sporadique",  "haute",    NA, 100, 100, 2.0, 1 },
    [TK_PAX]  = { "T_pax",  "traitement du groupe de passagers",        "sporadique",  "haute",    ND, 100, 100, 0.5, 1 },
    [TK_T3]   = { "T3",     "prediction IA du risque",                  "sporadique",  "moyenne",  NB, 200, 200, 0.1, 0 },
    [TK_T2]   = { "T2",     "surveillance de la file de securite",      "periodique",  "moyenne",  ND, 500, 500, 2.0, 0 },
    [TK_LOG]  = { "T_log",  "journal et traces (tache differee)",       "aperiodique", "differee", -1, 0,   0,   0,   0 },
};
static const int APP_TASKS[] = { TK_GATE, TK_T1, TK_T4, TK_T4A, TK_T4B, TK_PAX, TK_T3, TK_T2 };
#define NAPP ((int)(sizeof APP_TASKS / sizeof APP_TASKS[0]))
static int PRIO[NTASK];

/* Politique choisie : Deadline Monotonic. Plus la deadline est courte, plus la priorite SCHED_FIFO est haute.
 * GEN (monde exterieur) et RX (reception des messages, tres courte) sont au-dessus des taches applicatives ;
 * T_log (journal) est une tache differee en ordonnancement normal (SCHED_OTHER). */
static void compute_dm_priorities(void)
{
    int order[NAPP];
    memcpy(order, APP_TASKS, sizeof order);
    for (int i = 1; i < NAPP; i++)                       /* tri stable par (D, depart) */
        for (int j = i; j > 0; j--) {
            const task_t *a = &TASK[order[j - 1]], *b = &TASK[order[j]];
            if (a->D_ms > b->D_ms || (a->D_ms == b->D_ms && a->tb > b->tb)) { int t = order[j]; order[j] = order[j - 1]; order[j - 1] = t; }
            else break;
        }
    int p = 90;
    for (int i = 0; i < NAPP; i++) {
        if (i > 0 && (TASK[order[i]].D_ms != TASK[order[i - 1]].D_ms || TASK[order[i]].tb != TASK[order[i - 1]].tb)) p -= 2;
        PRIO[order[i]] = p;
    }
    PRIO[TK_GEN] = 95; PRIO[TK_RX] = 92; PRIO[TK_LOG] = 0;
}

/* ================================================================== temps */
static int64_t now_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000000000LL + t.tv_nsec;
}
static int64_t now_rt(void)
{
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    return (int64_t)t.tv_sec * 1000000000LL + t.tv_nsec;
}
static void busy_us(long us)
{
    int64_t end = now_ns() + us * 1000LL;
    while (now_ns() < end) { }
}
static void sleep_ms(long ms)
{
    struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}
static void sleep_until(int64_t t)
{
    struct timespec ts = { (time_t)(t / 1000000000LL), (long)(t % 1000000000LL) };
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR) { }
}
static struct timespec deadline_rt(long ms)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
    return ts;
}

static atomic_int g_rt_ok, g_rt_fail;
static void set_task_prio(int task)
{
    if (task == TK_LOG) return;                       /* tache differee : ordonnancement normal */
    struct sched_param sp = { .sched_priority = PRIO[task] };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) == 0) atomic_store(&g_rt_ok, 1);
    else atomic_store(&g_rt_fail, 1);
}
/* Tous les mutex du systeme utilisent l'heritage de priorite (M4) : pas d'inversion de priorite non bornee. */
static void pi_mutex_init(pthread_mutex_t *m)
{
    pthread_mutexattr_t at;
    pthread_mutexattr_init(&at);
    pthread_mutexattr_setprotocol(&at, PTHREAD_PRIO_INHERIT);
    pthread_mutex_init(m, &at);
    pthread_mutexattr_destroy(&at);
}

/* ================================================================== message */
enum {
    M_HELLO = 1, M_READY, M_START, M_SHUTDOWN, M_RESET, M_SENSOR_QUEUE, M_FLIGHT_EVENT, M_QUEUE_ALERT, M_RISK,
    M_GATE_ALERT, M_GATE_REQ, M_GATE_ASSIGNED, M_BUS_REQ, M_BUS_ASSIGNED, M_PAX_REQ, M_PAX_DONE, M_DECISION,
    M_STATE_REQ, M_STATE_REP, M_STATS_REQ, M_STATS_REP, M_NTYPES
};
static const char *TYPE_NAME[M_NTYPES] = {
    "?", "HELLO", "READY", "START", "SHUTDOWN", "RESET", "SENSOR_QUEUE", "FLIGHT_EVENT", "QUEUE_ALERT", "RISK",
    "GATE_ALERT", "GATE_REQ", "GATE_ASSIGNED", "BUS_REQ", "BUS_ASSIGNED", "PAX_REQ", "PAX_DONE", "DECISION",
    "STATE_REQ", "STATE_REP", "STATS_REQ", "STATS_REP"
};
#define F_REEVAL  0x01   /* RISK recalcule apres une alerte de file                 */
#define F_ESCORT  0x02   /* accompagnement prioritaire (fast-track securite)        */
#define F_GATECHG 0x04   /* FLIGHT_EVENT : la porte du vol a change                 */
#define F_LOAD    0x08   /* scenario de surcharge (journal reduit)                  */

typedef struct __attribute__((packed)) {
    uint32_t magic;
    uint32_t id;          /* identifiant unique : (noeud << 24) | compteur          */
    uint32_t seq;         /* numero de sequence sur le lien src -> dst               */
    uint32_t corr;        /* id du message qui a provoque celui-ci                   */
    int64_t  t_event;     /* horodatage de l'evenement initial (horloge de A)        */
    int64_t  t_send;      /* horodatage d'emission de ce message                     */
    int64_t  t0_rt;       /* START : debut du scenario (CLOCK_REALTIME)              */
    double   risk, value, value2;
    double   x[RISK_N_FEATURES];
    int32_t  run, evt, flight, budget_ms, version;
    int16_t  gate, bus;
    uint16_t type;
    uint8_t  src, dst, flags, cls, task, mode;
    char     name[8];
    /* champs locaux (remplis par le recepteur) */
    int64_t  t_recv, t_pop;
    int32_t  overtaken, pad;
} msg_t;
_Static_assert(sizeof(msg_t) == 200, "taille du message");

/* ================================================================== configuration du noeud */
static int   g_self;
static char  g_hosts[NNODES][64] = { "127.0.0.1", "127.0.0.1", "127.0.0.1", "127.0.0.1" };
static int   g_port = 7800;
static const char *g_model_path = "model_lr.txt";
static char  g_tag[48];
static int   g_speed_ms = 1000;      /* duree reelle d'une minute simulee (ms)  */
int          g_load_mode;            /* 1 : scenario de surcharge (journal reduit) */
static int   g_nosync;               /* demonstration : GateManager sans mutex ni semaphore */
static int64_t g_t0_rt, g_t0_mono;   /* debut du scenario (10:05:00) */
static atomic_int g_started, g_stopping, g_seq_err, g_peer_lost;
static atomic_uint g_msg_counter;
static int   g_run;                  /* palier de surcharge en cours (N) */

static FILE *fopen_tag(const char *name)
{
    char path[160];
    snprintf(path, sizeof path, "%s_%s", g_tag, name);
    return fopen(path, "w");
}

/* temps simule (secondes depuis minuit) correspondant a un instant reel */
static double sim_of_rt(int64_t t_rt)
{
    if (!g_t0_rt) return SIM_START_S;
    return SIM_START_S + (double)(t_rt - g_t0_rt) / 1e6 / g_speed_ms * 60.0;
}
static const char *sim_str(double s, char *b)
{
    if (s < 0) s = 0;
    int h = (int)(s / 3600), mi = (int)(s / 60) % 60;
    double se = s - h * 3600 - mi * 60;
    snprintf(b, 24, "%02d:%02d:%06.3f", h, mi, se);
    return b;
}

/* ================================================================== envoi / reception bruts */
static int             out_fd[NNODES] = { -1, -1, -1, -1 };
static pthread_mutex_t out_mx[NNODES];
static uint32_t        out_seq[NNODES];

static int read_full(int fd, void *p, size_t n)
{
    char *c = p;
    while (n) {
        ssize_t r = read(fd, c, n);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return -1;
        c += r; n -= (size_t)r;
    }
    return 0;
}
static int write_full(int fd, const void *p, size_t n)
{
    const char *c = p;
    while (n) {
        ssize_t r = send(fd, c, n, MSG_NOSIGNAL);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return -1;
        c += r; n -= (size_t)r;
    }
    return 0;
}
static msg_t mk(int type, const msg_t *from)
{
    msg_t m;
    if (from) m = *from; else { memset(&m, 0, sizeof m); m.gate = -1; m.bus = -1; m.flight = -1; m.evt = -1; }
    m.type = (uint16_t)type;
    m.corr = from ? from->id : 0;
    m.overtaken = 0;
    return m;
}
/* message emis par une tache : herite du contexte de 'from' et ajoute l'echeance de la tache emettrice
 * au budget de bout en bout de la chaine */
static msg_t fwd(int type, const msg_t *from, int task)
{
    msg_t m = mk(type, from);
    m.task = (uint8_t)task;
    m.budget_ms = (from ? from->budget_ms : 0) + (int)TASK[task].D_ms;
    return m;
}
static uint32_t send_to(int dst, msg_t m)
{
    m.magic = MAGIC;
    m.src = (uint8_t)g_self;
    m.dst = (uint8_t)dst;
    m.run = g_run;
    if (g_load_mode) m.flags |= F_LOAD;
    m.id = ((uint32_t)g_self << 24) | (atomic_fetch_add(&g_msg_counter, 1) & 0xFFFFFF);
    pthread_mutex_lock(&out_mx[dst]);
    m.seq = ++out_seq[dst];
    m.t_send = now_ns();
    int rc = out_fd[dst] >= 0 ? write_full(out_fd[dst], &m, sizeof m) : -1;
    pthread_mutex_unlock(&out_mx[dst]);
    if (rc != 0 && !atomic_load(&g_stopping))
        fprintf(stderr, "[%c] erreur d'envoi vers %c\n", NODE_CH[g_self], NODE_CH[dst]);
    return m.id;
}

/* ================================================================== journal : T_log (tache differee) */
/* Les taches temps reel n'ecrivent jamais sur la console : elles deposent une ligne dans un tampon,
 * T_log (SCHED_OTHER) l'affiche et l'enregistre. Un printf ne peut donc pas allonger leur temps de reponse. */
typedef struct { int64_t t_rt, t_mono, t_evt; int task, ui; char txt[400]; } logrec_t;
#define LOGCAP 16384
static logrec_t       *g_log;
static int             g_log_head, g_log_count, g_log_lost;
static pthread_mutex_t g_log_mx;
static pthread_cond_t  g_log_cv = PTHREAD_COND_INITIALIZER;
static FILE           *g_chrono, *g_ui;      /* g_ui : journal structure (JSON) lu par l'interface web */
static atomic_int      g_log_stop;
static pthread_t       g_log_thread;

static void elog(int task, int64_t t_evt, const char *fmt, ...)
{
    logrec_t r;
    r.t_rt = now_rt(); r.t_mono = now_ns(); r.t_evt = t_evt; r.task = task; r.ui = 0;
    va_list ap; va_start(ap, fmt); vsnprintf(r.txt, sizeof r.txt, fmt, ap); va_end(ap);
    pthread_mutex_lock(&g_log_mx);
    if (g_log_count < LOGCAP) { g_log[(g_log_head + g_log_count) % LOGCAP] = r; g_log_count++; pthread_cond_signal(&g_log_cv); }
    else g_log_lost++;
    pthread_mutex_unlock(&g_log_mx);
}
/* Enregistrement structure pour l'interface web : corps JSON ("k":"risk","flight":"TU701",...), ecrit par T_log
 * dans <tag>_ui_<noeud>.jsonl. Comme le journal texte, il ne coute qu'une copie en memoire a la tache temps reel. */
static void uilog_v(int force, int task, int64_t t_evt, const char *fmt, va_list ap)
{
    extern int g_load_mode;
    if (g_load_mode && !force) return;                /* surcharge : seulement les resultats par palier */
    logrec_t r;
    r.t_rt = now_rt(); r.t_mono = now_ns(); r.t_evt = t_evt; r.task = task; r.ui = 1;
    vsnprintf(r.txt, sizeof r.txt, fmt, ap);
    pthread_mutex_lock(&g_log_mx);
    if (g_log_count < LOGCAP) { g_log[(g_log_head + g_log_count) % LOGCAP] = r; g_log_count++; pthread_cond_signal(&g_log_cv); }
    else g_log_lost++;
    pthread_mutex_unlock(&g_log_mx);
}
static void uilog(int task, int64_t t_evt, const char *fmt, ...)
{
    va_list ap; va_start(ap, fmt); uilog_v(0, task, t_evt, fmt, ap); va_end(ap);
}
static void uilog_always(int task, int64_t t_evt, const char *fmt, ...)
{
    va_list ap; va_start(ap, fmt); uilog_v(1, task, t_evt, fmt, ap); va_end(ap);
}
/* journal detaille : supprime pendant la surcharge (des milliers de lignes) */
#define dlog(...) do { if (!g_load_mode) elog(__VA_ARGS__); } while (0)

/* heure simulee d'un instant de l'horloge monotone locale (meme horloge que A sur une seule machine) */
static double sim_of_mono(int64_t t)
{
    if (!g_t0_mono) return SIM_START_S;
    return SIM_START_S + (double)(t - g_t0_mono) / 1e6 / g_speed_ms * 60.0;
}
/* Une ligne de chronologie : heure simulee de l'evenement d'origine + temps REEL ecoule depuis cet evenement.
 * (le temps simule est compresse : 1 minute = g_speed_ms ms ; le temps de traitement, lui, est affiche en ms reelles) */
static void chrono_format(char *out, size_t n, int64_t t_mono, int64_t t_evt, char node, const char *task, const char *txt)
{
    char sb[24], hh[16], eb[24];
    if (t_evt > 0) {
        sim_str(sim_of_mono(t_evt), sb);
        snprintf(eb, sizeof eb, "+%9.3f ms", (t_mono - t_evt) / 1e6);
    } else {
        sim_str(sim_of_mono(t_mono), sb);
        snprintf(eb, sizeof eb, "%12s", "");
    }
    snprintf(hh, sizeof hh, "%.8s", sb);
    snprintf(out, n, "%s %s  %c %-6s  %s", hh, eb, node, task, txt);
}
static int g_local;                  /* mode local : seul A affiche en direct, B/C/D ecrivent leur fichier */
static void log_print(const logrec_t *r)
{
    if (r->ui) {
        if (g_ui) {
            fprintf(g_ui, "{\"t\":%lld,\"te\":%lld,\"n\":\"%c\",\"task\":\"%s\",%s}\n", (long long)r->t_mono,
                    (long long)r->t_evt, NODE_CH[g_self], TASK[r->task].name, r->txt);
            fflush(g_ui);
        }
        return;
    }
    char line[600];
    chrono_format(line, sizeof line, r->t_mono, r->t_evt, NODE_CH[g_self], TASK[r->task].name, r->txt);
    if (!g_local || g_self == NA) printf("%s\n", line);
    if (g_chrono) {
        char t[sizeof r->txt];
        snprintf(t, sizeof t, "%s", r->txt);
        for (char *c = t; *c; c++) if (*c == '\t') *c = ' ';
        fprintf(g_chrono, "%lld\t%lld\t%c\t%s\t%s\n", (long long)r->t_mono, (long long)r->t_evt, NODE_CH[g_self],
                TASK[r->task].name, t);
        fflush(g_chrono);                /* A relit les fichiers des autres noeuds pour la chronologie consolidee */
    }
}
static void *thread_log(void *a)
{
    (void)a;
    set_task_prio(TK_LOG);
    for (;;) {
        pthread_mutex_lock(&g_log_mx);
        while (g_log_count == 0 && !atomic_load(&g_log_stop)) pthread_cond_wait(&g_log_cv, &g_log_mx);
        if (g_log_count == 0 && atomic_load(&g_log_stop)) { pthread_mutex_unlock(&g_log_mx); break; }
        logrec_t r = g_log[g_log_head];
        g_log_head = (g_log_head + 1) % LOGCAP; g_log_count--;
        pthread_mutex_unlock(&g_log_mx);
        log_print(&r);
    }
    fflush(stdout);
    return NULL;
}
static void log_start(void)
{
    g_log = calloc(LOGCAP, sizeof *g_log);
    pi_mutex_init(&g_log_mx);
    g_chrono = fopen_tag((char[]){ 'c', 'h', 'r', 'o', 'n', 'o', '_', NODE_CH[g_self], '.', 't', 's', 'v', 0 });
    if (g_chrono) fprintf(g_chrono, "t_mono_ns\tt_event_ns\tnoeud\ttache\ttexte\n");
    g_ui = fopen_tag((char[]){ 'u', 'i', '_', NODE_CH[g_self], '.', 'j', 's', 'o', 'n', 'l', 0 });
    pthread_create(&g_log_thread, NULL, thread_log, NULL);
}
static void log_stop(void)
{
    atomic_store(&g_log_stop, 1);
    pthread_mutex_lock(&g_log_mx); pthread_cond_broadcast(&g_log_cv); pthread_mutex_unlock(&g_log_mx);
    pthread_join(g_log_thread, NULL);
    if (g_chrono) { fclose(g_chrono); g_chrono = NULL; }
    if (g_ui) { fclose(g_ui); g_ui = NULL; }
    if (g_log_lost) fprintf(stderr, "[%c] journal : %d lignes perdues (tampon plein)\n", NODE_CH[g_self], g_log_lost);
}

/* ================================================================== mesure des jobs (temps de reponse, deadlines) */
typedef struct { int run, task, flight, evt; int64_t act, start, end; } job_t;
typedef struct { long n, miss; double sumC, maxC, sumR, maxR; } tstat_t;
static job_t          *g_jobs;
static size_t          g_njobs, g_capjobs;
static tstat_t         g_stat[NTASK];
static pthread_mutex_t g_job_mx;

/* act = activation (reveil periodique ou arrivee du message), start = debut d'execution, fin = maintenant.
 * C = fin - debut, R = fin - activation ; deadline manquee si R > D. */
static void job_done(int task, int flight, int evt, int64_t act, int64_t start)
{
    int64_t end = now_ns();
    double C = (end - start) / 1e6, R = (end - act) / 1e6;
    pthread_mutex_lock(&g_job_mx);
    if (g_njobs == g_capjobs) { g_capjobs = g_capjobs ? 2 * g_capjobs : 4096; g_jobs = realloc(g_jobs, g_capjobs * sizeof *g_jobs); }
    g_jobs[g_njobs++] = (job_t){ g_run, task, flight, evt, act, start, end };
    tstat_t *s = &g_stat[task];
    s->n++; s->sumC += C; s->sumR += R;
    if (C > s->maxC) s->maxC = C;
    if (R > s->maxR) s->maxR = R;
    if (TASK[task].D_ms > 0 && R > TASK[task].D_ms) s->miss++;
    pthread_mutex_unlock(&g_job_mx);
}
/* noeud C : attente des demandes de risque dans la file, par classe IA (effet direct de l'ordonnancement intelligent) */
static double g_wsum[3], g_wmax[3];
static long   g_wn[3];
static void stats_reset(void)
{
    pthread_mutex_lock(&g_job_mx);
    memset(g_stat, 0, sizeof g_stat);
    memset(g_wsum, 0, sizeof g_wsum); memset(g_wmax, 0, sizeof g_wmax); memset(g_wn, 0, sizeof g_wn);
    pthread_mutex_unlock(&g_job_mx);
}

/* ================================================================== trace des messages recus */
typedef struct { int run, evt, flight, cls, type, src, dst; uint32_t id, seq, corr; int64_t t_event, t_send, t_recv, t_pop; } trace_t;
static trace_t        *g_trace;
static size_t          g_ntrace, g_captrace;
static pthread_mutex_t g_trace_mx;
static void trace_add(const msg_t *m)
{
    pthread_mutex_lock(&g_trace_mx);
    if (g_ntrace == g_captrace) { g_captrace = g_captrace ? 2 * g_captrace : 4096; g_trace = realloc(g_trace, g_captrace * sizeof *g_trace); }
    g_trace[g_ntrace++] = (trace_t){ m->run, m->evt, m->flight, m->cls, m->type, m->src, m->dst, m->id, m->seq, m->corr,
                                     m->t_event, m->t_send, m->t_recv, m->t_pop };
    pthread_mutex_unlock(&g_trace_mx);
}
static void traces_write(void)
{
    char name[32];
    snprintf(name, sizeof name, "msgs_%c.csv", NODE_CH[g_self]);
    FILE *f = fopen_tag(name);
    if (f) {
        fprintf(f, "run,evt,flight,cls,id,seq,corr,type,src,dst,t_event_ns,t_send_ns,t_recv_ns,t_pop_ns,comm_us,file_us\n");
        for (size_t i = 0; i < g_ntrace; i++) {
            const trace_t *t = &g_trace[i];
            fprintf(f, "%d,%d,%d,%d,%u,%u,%u,%s,%c,%c,%lld,%lld,%lld,%lld,%.3f,%.3f\n", t->run, t->evt, t->flight, t->cls,
                    t->id, t->seq, t->corr, TYPE_NAME[t->type], NODE_CH[t->src], NODE_CH[t->dst], (long long)t->t_event,
                    (long long)t->t_send, (long long)t->t_recv, (long long)t->t_pop, (t->t_recv - t->t_send) / 1e3,
                    t->t_pop ? (t->t_pop - t->t_recv) / 1e3 : 0.0);
        }
        fclose(f);
    }
    snprintf(name, sizeof name, "jobs_%c.csv", NODE_CH[g_self]);
    f = fopen_tag(name);
    if (f) {
        fprintf(f, "run,noeud,tache,flight,evt,D_ms,prio,act_ns,start_ns,end_ns,C_ms,R_ms,deadline_ok\n");
        for (size_t i = 0; i < g_njobs; i++) {
            const job_t *j = &g_jobs[i];
            double R = (j->end - j->act) / 1e6;
            fprintf(f, "%d,%c,%s,%d,%d,%.0f,%d,%lld,%lld,%lld,%.4f,%.4f,%d\n", j->run, NODE_CH[g_self], TASK[j->task].name,
                    j->flight, j->evt, TASK[j->task].D_ms, PRIO[j->task], (long long)j->act, (long long)j->start,
                    (long long)j->end, (j->end - j->start) / 1e6, R, TASK[j->task].D_ms <= 0 || R <= TASK[j->task].D_ms);
        }
        fclose(f);
    }
}

/* ================================================================== files de messages (moniteurs) */
typedef struct {
    msg_t *buf;
    int head, count, by_prio, cap;
    pthread_mutex_t m;
    pthread_cond_t c;
} inbox_t;
#define QAT(q, i) (q)->buf[((q)->head + (i)) % (q)->cap]

static void inbox_init(inbox_t *q, int by_prio, int cap)
{
    q->buf = calloc((size_t)cap, sizeof(msg_t));
    q->cap = cap; q->by_prio = by_prio; q->head = q->count = 0;
    pi_mutex_init(&q->m);
    pthread_cond_init(&q->c, NULL);
}
static void inbox_push(inbox_t *q, const msg_t *e)
{
    pthread_mutex_lock(&q->m);
    if (q->count < q->cap) { QAT(q, q->count) = *e; q->count++; pthread_cond_signal(&q->c); }
    else fprintf(stderr, "[%c] file pleine : message perdu\n", NODE_CH[g_self]);
    pthread_mutex_unlock(&q->m);
}
static int prio_of(double r) { return r >= SEUIL_CRIT ? 2 : r >= SEUIL_SURV ? 1 : 0; }
static const char *CLS_NAME[3] = { "faible", "a surveiller", "CRITIQUE" };

/* Ordonnancement intelligent (M6) : rang = classe de risque IA ; 3 si la demande attend depuis plus de 80 ms
 * (vieillissement : aucune demande n'est repoussee indefiniment) ; a rang egal, la plus ancienne.
 * Pour un RISK, la classe est calculee ici a partir du risque : c'est C qui la fixe. */
static int rank(const msg_t *e, int64_t t)
{
    if (e->type == M_SHUTDOWN || e->type == M_RESET) return -1;
    if (t - e->t_recv >= AGING_NS) return 3;
    return e->type == M_RISK ? prio_of(e->risk) : e->cls;
}
static void inbox_pop(inbox_t *q, msg_t *e)
{
    pthread_mutex_lock(&q->m);
    while (q->count == 0) pthread_cond_wait(&q->c, &q->m);
    int best = 0;
    if (q->by_prio) {
        int64_t t = now_ns();
        int rbest = rank(&QAT(q, 0), t);
        for (int k = 1; k < q->count; k++) {
            int rk = rank(&QAT(q, k), t);
            if (rk > rbest) { best = k; rbest = rk; }
        }
    }
    *e = QAT(q, best);
    for (int k = best; k > 0; k--) QAT(q, k) = QAT(q, k - 1);
    q->head = (q->head + 1) % q->cap;
    q->count--;
    pthread_mutex_unlock(&q->m);
    e->t_pop = now_ns();
    e->overtaken = best;                 /* nombre de demandes plus anciennes depassees */
}
static inbox_t g_in;                    /* file des messages recus par le noeud */

/* ================================================================== statistiques recues (A) */
typedef struct { int have; long n, miss; double meanC, maxC, meanR, maxR; } rstat_t;
static struct {
    pthread_mutex_t mx; pthread_cond_t cv;
    int ready, stats_done;
    rstat_t st[NTASK];
    double wmean[3], wmax[3], wn[3];          /* attente dans la file de C par classe */
    int rt_ok[NNODES], rt_fail[NNODES];
} S = { .mx = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };

static void stats_reply(int dst)
{
    tstat_t loc[NTASK];
    pthread_mutex_lock(&g_job_mx);
    memcpy(loc, g_stat, sizeof loc);
    pthread_mutex_unlock(&g_job_mx);
    for (int t = 0; t < NTASK; t++) {
        if (!loc[t].n) continue;
        msg_t r = mk(M_STATS_REP, NULL);
        r.task = (uint8_t)t;
        r.x[0] = loc[t].n; r.x[1] = loc[t].sumC / loc[t].n; r.x[2] = loc[t].maxC;
        r.x[3] = loc[t].sumR / loc[t].n; r.x[4] = loc[t].maxR; r.x[5] = loc[t].miss;
        send_to(dst, r);
    }
    if (g_self == NC) {
        msg_t w = mk(M_STATS_REP, NULL);
        w.task = 254;
        pthread_mutex_lock(&g_job_mx);
        for (int c = 0; c < 3; c++) { w.x[c] = g_wn[c] ? g_wsum[c] / g_wn[c] : 0; w.x[3 + c] = g_wmax[c]; w.x[6 + c] = g_wn[c]; }
        pthread_mutex_unlock(&g_job_mx);
        send_to(dst, w);
    }
    msg_t end = mk(M_STATS_REP, NULL);
    end.task = 255; end.x[0] = atomic_load(&g_rt_ok); end.x[1] = atomic_load(&g_rt_fail);
    send_to(dst, end);
}
static void stats_store(const msg_t *m, int node)
{
    pthread_mutex_lock(&S.mx);
    if (m->task == 255) {
        S.rt_ok[node] = (int)m->x[0]; S.rt_fail[node] = (int)m->x[1];
        S.stats_done++;
        pthread_cond_broadcast(&S.cv);
    } else if (m->task == 254) {
        for (int c = 0; c < 3; c++) { S.wmean[c] = m->x[c]; S.wmax[c] = m->x[3 + c]; S.wn[c] = m->x[6 + c]; }
    } else if (m->task < NTASK) {
        rstat_t *s = &S.st[m->task];
        double n0 = s->have ? s->n : 0, n1 = m->x[0];           /* T4a et T4b : deux threads, meme tache */
        s->meanC = (s->meanC * n0 + m->x[1] * n1) / (n0 + n1);
        s->meanR = (s->meanR * n0 + m->x[3] * n1) / (n0 + n1);
        if (!s->have || m->x[2] > s->maxC) s->maxC = m->x[2];
        if (!s->have || m->x[4] > s->maxR) s->maxR = m->x[4];
        s->n = (long)(n0 + n1); s->miss += (long)m->x[5]; s->have = 1;
    }
    pthread_mutex_unlock(&S.mx);
}

/* ================================================================== reception (1 thread par lien) */
static void on_link_lost(int src);
static void on_start(const msg_t *m);
static void sensor_set(const msg_t *m);
static void state_rep_store(const msg_t *m);

typedef struct { int fd, src; } rx_arg_t;
static void *thread_rx(void *a)
{
    rx_arg_t arg = *(rx_arg_t *)a; free(a);
    set_task_prio(TK_RX);
    uint32_t expect = 1;
    msg_t m;
    while (read_full(arg.fd, &m, sizeof m) == 0) {
        m.t_recv = now_ns();
        if (m.magic != MAGIC) { fprintf(stderr, "[%c] message corrompu\n", NODE_CH[g_self]); break; }
        if (m.seq != expect) atomic_fetch_add(&g_seq_err, 1);
        expect = m.seq + 1;
        m.t_pop = 0;
        switch (m.type) {                     /* messages de service : traites directement, hors files */
        case M_START:        on_start(&m); continue;
        case M_STATS_REQ:    stats_reply(m.src); continue;
        case M_STATS_REP:    stats_store(&m, m.src); continue;
        case M_STATE_REP:    trace_add(&m); state_rep_store(&m); continue;
        case M_SENSOR_QUEUE: trace_add(&m); sensor_set(&m); continue;
        case M_READY:
            pthread_mutex_lock(&S.mx); S.ready++; pthread_cond_broadcast(&S.cv); pthread_mutex_unlock(&S.mx);
            continue;
        case M_SHUTDOWN:     atomic_store(&g_stopping, 1); break;
        default: break;
        }
        inbox_push(&g_in, &m);
    }
    close(arg.fd);
    if (!atomic_load(&g_stopping)) on_link_lost(arg.src);
    return NULL;
}

/* ================================================================== maillage TCP */
static int listen_fd;
static void *thread_accept(void *a)
{
    (void)a;
    for (int got = 0; got < NNODES - 1;) {
        int fd = accept(listen_fd, NULL, NULL);
        if (fd < 0) { if (errno == EINTR) continue; perror("accept"); exit(1); }
        msg_t h;
        if (read_full(fd, &h, sizeof h) != 0 || h.magic != MAGIC || h.type != M_HELLO) { close(fd); continue; }
        rx_arg_t *arg = malloc(sizeof *arg);
        arg->fd = fd; arg->src = h.src;
        pthread_t t;
        pthread_create(&t, NULL, thread_rx, arg);
        pthread_detach(t);
        got++;
    }
    return NULL;
}
static void mesh_connect(void)
{
    for (int i = 0; i < NNODES; i++) pi_mutex_init(&out_mx[i]);
    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = { .sin_family = AF_INET, .sin_port = htons((uint16_t)(g_port + g_self)),
                              .sin_addr.s_addr = htonl(INADDR_ANY) };
    if (bind(listen_fd, (struct sockaddr *)&sa, sizeof sa) != 0 || listen(listen_fd, 8) != 0) {
        fprintf(stderr, "[%c] port %d indisponible\n", NODE_CH[g_self], g_port + g_self);
        exit(1);
    }
    pthread_t ta;
    pthread_create(&ta, NULL, thread_accept, NULL);
    for (int j = 0; j < NNODES; j++) {
        if (j == g_self) continue;
        char port[16];
        snprintf(port, sizeof port, "%d", g_port + j);
        int fd = -1;
        for (int tries = 0; tries < 600 && fd < 0; tries++) {
            struct addrinfo hints = { .ai_family = AF_INET, .ai_socktype = SOCK_STREAM }, *res;
            if (getaddrinfo(g_hosts[j], port, &hints, &res) == 0) {
                fd = socket(AF_INET, SOCK_STREAM, 0);
                if (connect(fd, res->ai_addr, res->ai_addrlen) != 0) { close(fd); fd = -1; }
                freeaddrinfo(res);
            }
            if (fd < 0) sleep_ms(50);
        }
        if (fd < 0) { fprintf(stderr, "[%c] impossible de joindre %c (%s:%s)\n", NODE_CH[g_self], NODE_CH[j], g_hosts[j], port); exit(1); }
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        out_fd[j] = fd;
        msg_t h = mk(M_HELLO, NULL);
        h.magic = MAGIC; h.src = (uint8_t)g_self; h.dst = (uint8_t)j; h.seq = 0;
        write_full(fd, &h, sizeof h);
    }
    pthread_join(ta, NULL);
}

/* ================================================================== debut du scenario (B, C, D) */
static pthread_mutex_t g_start_mx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_start_cv = PTHREAD_COND_INITIALIZER;
static void on_start(const msg_t *m)
{
    pthread_mutex_lock(&g_start_mx);
    g_t0_rt = m->t0_rt;
    g_t0_mono = now_ns() + (m->t0_rt - now_rt());      /* meme instant dans l'horloge monotone locale */
    g_speed_ms = (int)m->value;
    g_load_mode = m->mode;
    atomic_store(&g_started, 1);
    pthread_cond_broadcast(&g_start_cv);
    pthread_mutex_unlock(&g_start_mx);
}
static void wait_start(void)
{
    pthread_mutex_lock(&g_start_mx);
    while (!atomic_load(&g_started) && !atomic_load(&g_stopping)) pthread_cond_wait(&g_start_cv, &g_start_mx);
    pthread_mutex_unlock(&g_start_mx);
}

static const char *gate_name(int g, char *b)
{
    if (g < 0) snprintf(b, 16, "aucune");
    else snprintf(b, 16, "G%d", 10 + g);
    return b;
}
#define GATE(n) ((n) - 10)

static void node_exit(const char *extra)
{
    atomic_store(&g_stopping, 1);
    log_stop();
    traces_write();
    printf("[%c] arret : %zu messages recus, %zu jobs, erreurs de sequence = %d, SCHED_FIFO %s%s%s\n", NODE_CH[g_self],
           g_ntrace, g_njobs, atomic_load(&g_seq_err), atomic_load(&g_rt_ok) ? "actif" : "inactif",
           extra ? " | " : "", extra ? extra : "");
    fflush(stdout);
    _exit(0);
}

/* ================================================================== NOEUD B : IA (T3) */
static risk_model_t g_model;
static void node_B(void)
{
    static struct { int active; double x[RISK_N_FEATURES]; char name[8]; } ctx[MAXF];
    double queue = QUEUE_BASE, rate = RATE_BASE;
    double sum_inf = 0, max_inf = 0;
    long n_inf = 0;
    set_task_prio(TK_T3);
    for (;;) {
        msg_t m;
        inbox_pop(&g_in, &m);
        trace_add(&m);
        if (m.type == M_SHUTDOWN) {
            char b[96];
            snprintf(b, sizeof b, "%ld inferences, moy %.2f us, max %.2f us", n_inf, n_inf ? sum_inf / n_inf : 0, max_inf);
            node_exit(b);
        }
        if (m.type == M_RESET) { memset(ctx, 0, sizeof ctx); queue = QUEUE_BASE; rate = RATE_BASE; g_run = m.run; stats_reset(); continue; }
        if (m.flight >= MAXF) continue;

        int nvols = 0;
        int targets[MAXF];
        if (m.type == M_FLIGHT_EVENT && m.flight >= 0) {
            ctx[m.flight].active = 1;
            memcpy(ctx[m.flight].x, m.x, sizeof m.x);
            memcpy(ctx[m.flight].name, m.name, sizeof m.name);
            targets[nvols++] = m.flight;
        } else if (m.type == M_QUEUE_ALERT) {         /* nouvelle file : reevaluer tous les vols connus */
            queue = m.value; rate = m.value2 > 0 ? m.value2 : RATE_BASE;
            for (int f = 0; f < MAXF; f++) if (ctx[f].active) targets[nvols++] = f;
            dlog(TK_T3, m.t_event, "file de securite = %.0f personnes : reevaluation de %d vol(s)", queue, nvols);
        } else continue;

        busy_us((long)(TASK[TK_T3].C_ms * 1000));    /* preparation des donnees (C simule) */
        for (int i = 0; i < nvols; i++) {
            int f = targets[i];
            double x[RISK_N_FEATURES];
            memcpy(x, ctx[f].x, sizeof x);
            x[RISK_SECURITY_QUEUE] = queue;
            x[RISK_SECURITY_RATE] = rate;
            x[RISK_ESTIMATED_TRANSFER] = ctx[f].x[RISK_ESTIMATED_TRANSFER] + (queue - QUEUE_BASE) / rate;
            int64_t t0 = now_ns();
            double r = risk_model_predict(&g_model, x);           /* inference reelle (M2) */
            double us = (now_ns() - t0) / 1e3;
            n_inf++; sum_inf += us; if (us > max_inf) max_inf = us;
            msg_t o = fwd(M_RISK, &m, TK_T3);
            o.flight = f; memcpy(o.name, ctx[f].name, sizeof o.name);
            memcpy(o.x, x, sizeof x);
            o.risk = r; o.value = us;
            o.flags = (uint8_t)((m.flags & F_LOAD) | (m.type == M_QUEUE_ALERT ? F_REEVAL : 0));
            dlog(TK_T3, m.t_event, "%s : risque %.1f %% (retard %.0f min, file %.0f, porte changee %s) inference %.2f us -> RISK vers C",
                 o.name, 100 * r, x[RISK_DELAY], queue, x[RISK_GATE_CHANGED] > 0 ? "oui" : "non", us);
            uilog(TK_T3, m.t_event, "\"k\":\"risk\",\"flight\":\"%s\",\"risk\":%.4f,\"reeval\":%d,\"queue\":%.0f,\"inf_us\":%.2f,"
                  "\"delay\":%.0f,\"gate_changed\":%d", o.name, r, m.type == M_QUEUE_ALERT, queue, us, x[RISK_DELAY], x[RISK_GATE_CHANGED] > 0);
            send_to(NC, o);
        }
        job_done(TK_T3, m.flight, m.evt, m.t_recv, m.t_pop);
    }
}

/* ================================================================== NOEUD C : decision (T4) */
static void node_C(void)
{
    typedef struct {
        int known; char name[8]; double risk; int cls;
        int needs_gate, gate, gate_pend, gate_fail;
        int bus, bus_pend, bus_fail;
        int pax_cls, pax_pend, escort; double transfer;
        int version, max_overtaken;
        double x[RISK_N_FEATURES];
    } cf_t;
    static cf_t cf[MAXF];
    int ndec = 0;
    set_task_prio(TK_T4);
    for (;;) {
        msg_t m;
        inbox_pop(&g_in, &m);
        if (m.type == M_RISK) m.cls = (uint8_t)prio_of(m.risk);
        trace_add(&m);
        if (m.type == M_SHUTDOWN) { char b[64]; snprintf(b, sizeof b, "%d decisions", ndec); node_exit(b); }
        if (m.type == M_RESET) { memset(cf, 0, sizeof cf); g_run = m.run; stats_reset(); continue; }
        if (m.type == M_STATE_REQ) {               /* vue de C, comparee par A a son GateManager */
            for (int f = 0; f < MAXF; f++) {
                if (!cf[f].known) continue;
                msg_t r = mk(M_STATE_REP, NULL);
                r.flight = f; r.gate = (int16_t)cf[f].gate; r.bus = (int16_t)cf[f].bus;
                memcpy(r.name, cf[f].name, sizeof r.name);
                send_to(NA, r);
            }
            msg_t end = mk(M_STATE_REP, NULL); end.flight = -1;
            send_to(NA, end);
            continue;
        }
        if (m.type == M_RISK) {                    /* classe fixee par C ; attente mesuree par classe */
            int c = prio_of(m.risk);
            double w = (m.t_pop - m.t_recv) / 1e6;
            m.cls = (uint8_t)c;
            pthread_mutex_lock(&g_job_mx);
            g_wsum[c] += w; g_wn[c]++; if (w > g_wmax[c]) g_wmax[c] = w;
            pthread_mutex_unlock(&g_job_mx);
        }
        if (m.flight < 0 || m.flight >= MAXF) continue;
        cf_t *f = &cf[m.flight];
        if (!f->known) {
            memset(f, 0, sizeof *f);
            f->known = 1; f->gate = m.gate; f->bus = -1;
            memcpy(f->name, m.name, sizeof f->name);
        }
        if (m.overtaken > f->max_overtaken) f->max_overtaken = m.overtaken;
        double wait_ms = (m.t_pop - m.t_recv) / 1e6;
        char gb[16];
        int decide = 0;

        switch (m.type) {
        case M_RISK: {
            busy_us((long)(TASK[TK_T4].C_ms * 1000));
            int old = f->cls;
            f->risk = m.risk; f->cls = prio_of(m.risk);         /* C fixe la classe a partir du risque IA */
            memcpy(f->x, m.x, sizeof f->x);
            char ov[64] = "";
            if (m.overtaken > 0) snprintf(ov, sizeof ov, ", servie avant %d demande(s) plus ancienne(s)", m.overtaken);
            dlog(TK_T4, m.t_event, "RISK %s %.1f %% -> classe %d %s (attente file %.3f ms%s)%s", f->name, 100 * m.risk,
                 f->cls, CLS_NAME[f->cls], wait_ms, ov, (m.flags & F_REEVAL) && f->cls != old ? " : classe modifiee" : "");
            uilog(TK_T4, m.t_event, "\"k\":\"class\",\"flight\":\"%s\",\"cls\":%d,\"risk\":%.4f,\"wait_ms\":%.3f,\"overtaken\":%d",
                  f->name, f->cls, m.risk, wait_ms, m.overtaken);
            decide = 1;
            if ((m.flags & F_REEVAL) && f->cls >= 1) f->pax_cls = -1;   /* nouvelle file : refaire le traitement passagers */
            break;
        }
        case M_GATE_ALERT:
            busy_us((long)(TASK[TK_T4].C_ms * 1000));
            f->needs_gate = 1; f->gate = -1; f->gate_fail = 0;
            dlog(TK_T4, m.t_event, "GATE_ALERT %s : porte %s perdue -> recherche d'une nouvelle porte (attente file %.3f ms)",
                 f->name, gate_name(m.value2 >= 0 ? (int)m.value2 : -1, gb), wait_ms);
            decide = 1;
            break;
        case M_GATE_ASSIGNED:                       /* reponses : la classe a pu changer entre-temps -> on revoit les actions */
            busy_us(200);
            f->gate_pend = 0;
            if (m.gate >= 0) { f->gate = m.gate; f->needs_gate = 0; }
            else { f->gate_fail = 1; f->needs_gate = 0; }
            decide = 1;
            break;
        case M_BUS_ASSIGNED:
            busy_us(200);
            f->bus_pend = 0;
            if (m.bus >= 0) f->bus = m.bus; else f->bus_fail = 1;
            decide = 1;
            break;
        case M_PAX_DONE:
            busy_us(200);
            f->pax_pend = 0; f->transfer = m.value; f->escort = (m.flags & F_ESCORT) != 0;
            decide = 1;
            break;
        default:
            continue;
        }

        if (decide) {                               /* actions decidees selon l'etat et la classe IA */
            if (f->needs_gate && !f->gate_pend) {
                msg_t o = fwd(M_GATE_REQ, &m, TK_T4);
                o.cls = (uint8_t)(f->cls > 0 ? f->cls : 1); o.risk = f->risk;
                memcpy(o.name, f->name, sizeof o.name);
                f->gate_pend = 1;
                dlog(TK_T4, m.t_event, "%s : GATE_REQ -> A (reservation d'une porte)", f->name);
                send_to(NA, o);
            }
            if (f->cls == 2 && f->bus < 0 && !f->bus_pend && !f->bus_fail) {
                msg_t o = fwd(M_BUS_REQ, &m, TK_T4);
                o.cls = 2; o.risk = f->risk; memcpy(o.name, f->name, sizeof o.name);
                f->bus_pend = 1;
                dlog(TK_T4, m.t_event, "%s : BUS_REQ -> A (bus dedie)", f->name);
                send_to(NA, o);
            }
            if (f->cls >= 1 && !f->pax_pend && f->pax_cls < f->cls) {
                msg_t o = fwd(M_PAX_REQ, &m, TK_T4);
                o.cls = (uint8_t)f->cls; o.risk = f->risk;
                memcpy(o.x, f->x, sizeof o.x); memcpy(o.name, f->name, sizeof o.name);
                f->pax_pend = 1; f->pax_cls = f->cls;
                dlog(TK_T4, m.t_event, "%s : PAX_REQ -> D (groupe de %.0f passagers, %s)", f->name, f->x[RISK_N_CONNECTING],
                     f->cls == 2 ? "accompagnement prioritaire" : "suivi standard");
                send_to(ND, o);
            }
        }
        if (!f->gate_pend && !f->bus_pend && !f->pax_pend) {    /* toutes les reponses recues : decision */
            msg_t d = fwd(M_DECISION, &m, TK_T4);
            d.version = ++f->version;
            d.gate = (int16_t)f->gate; d.bus = (int16_t)f->bus; d.risk = f->risk; d.cls = (uint8_t)f->cls;
            d.value = f->transfer; d.value2 = f->max_overtaken;
            d.flags = (uint8_t)((m.flags & F_LOAD) | (f->escort ? F_ESCORT : 0));
            memcpy(d.name, f->name, sizeof d.name);
            ndec++;
            dlog(TK_T4, m.t_event, "DECISION v%d %s : porte %s, %s, %s -> A", d.version, f->name,
                 f->gate_fail ? "aucune libre" : gate_name(f->gate, gb),
                 f->bus >= 0 ? "bus dedie" : f->bus_fail ? "pas de bus libre" : "sans bus",
                 f->escort ? "accompagnement prioritaire" : "sans accompagnement");
            send_to(NA, d);
        }
        job_done(TK_T4, m.flight, m.evt, m.t_recv, m.t_pop);
    }
}

/* ================================================================== NOEUD D : passagers (T2 + T_pax) */
static struct {
    pthread_mutex_t mx;
    double queue, rate, last_reported;
    int64_t t_event; int evt, pending;
} SENS;
static void sensor_set(const msg_t *m)
{
    pthread_mutex_lock(&SENS.mx);
    SENS.queue = m->value; SENS.t_event = m->t_event; SENS.evt = m->evt; SENS.pending = 1;
    pthread_mutex_unlock(&SENS.mx);
    dlog(TK_RX, m->t_event, "capteur de la file de securite : %.0f personnes", m->value);
    uilog(TK_RX, m->t_event, "\"k\":\"sensor\",\"queue\":%.0f", m->value);
}
static void sensor_reset(void)
{
    pthread_mutex_lock(&SENS.mx);
    SENS.queue = QUEUE_BASE; SENS.rate = RATE_BASE; SENS.last_reported = QUEUE_BASE; SENS.pending = 0;
    pthread_mutex_unlock(&SENS.mx);
}
static void *thread_T2(void *a)
{
    (void)a;
    set_task_prio(TK_T2);
    wait_start();
    int64_t period = (int64_t)(TASK[TK_T2].T_ms * 1e6), next = g_t0_mono + T2_PHASE_NS;
    while (!atomic_load(&g_stopping)) {
        sleep_until(next);
        if (atomic_load(&g_stopping)) break;
        int64_t act = next, start = now_ns();
        busy_us((long)(TASK[TK_T2].C_ms * 1000));               /* lecture des capteurs (C simule) */
        pthread_mutex_lock(&SENS.mx);
        double q = SENS.queue, last = SENS.last_reported, rate = SENS.rate;
        int64_t te = SENS.t_event; int evt = SENS.evt, pend = SENS.pending;
        int alert = pend && ((q >= QUEUE_THRESH && last < QUEUE_THRESH) || (q < QUEUE_THRESH && last >= QUEUE_THRESH)
                             || q - last >= QUEUE_DELTA || last - q >= QUEUE_DELTA);
        if (pend) SENS.pending = 0;
        if (alert) SENS.last_reported = q;
        pthread_mutex_unlock(&SENS.mx);
        if (alert) {
            msg_t o = mk(M_QUEUE_ALERT, NULL);
            o.t_event = te; o.evt = evt; o.task = TK_T2; o.budget_ms = (int)TASK[TK_T2].D_ms;
            o.value = q; o.value2 = rate;
            elog(TK_T2, te, "file de securite : %.0f personnes (seuil %d) -> QUEUE_ALERT vers B", q, QUEUE_THRESH);
            uilog(TK_T2, te, "\"k\":\"queue_alert\",\"queue\":%.0f,\"threshold\":%d", q, QUEUE_THRESH);
            send_to(NB, o);
        }
        job_done(TK_T2, -1, alert ? evt : -1, act, start);
        next += period;
        int64_t n = now_ns();
        while (next < n) next += period;                         /* depassement : on saute les reveils manques */
    }
    return NULL;
}
static void node_D(void)
{
    long ngroups = 0, npax = 0;
    pthread_t t2;
    pthread_create(&t2, NULL, thread_T2, NULL);
    set_task_prio(TK_PAX);
    for (;;) {
        msg_t m;
        inbox_pop(&g_in, &m);
        trace_add(&m);
        if (m.type == M_SHUTDOWN) {
            char b[64]; snprintf(b, sizeof b, "%ld groupes traites, %ld passagers", ngroups, npax);
            node_exit(b);
        }
        if (m.type == M_RESET) { sensor_reset(); g_run = m.run; stats_reset(); continue; }
        if (m.type != M_PAX_REQ) continue;
        busy_us((long)(TASK[TK_PAX].C_ms * 1000));
        pthread_mutex_lock(&SENS.mx);
        double q = SENS.queue, rate = SENS.rate;
        pthread_mutex_unlock(&SENS.mx);
        int escort = m.cls == 2;
        double t = m.x[RISK_GATE_DISTANCE] / 80.0 + (escort ? q / (2 * rate) : q / rate);   /* fast-track : file / 2 */
        ngroups++; npax += (long)m.x[RISK_N_CONNECTING];
        msg_t o = fwd(M_PAX_DONE, &m, TK_PAX);
        o.value = t;
        if (escort) o.flags |= F_ESCORT;
        dlog(TK_PAX, m.t_event, "%s : %.0f passagers en correspondance, transfert %.1f min%s -> PAX_DONE vers C", m.name,
             m.x[RISK_N_CONNECTING], t, escort ? " (accompagnement + file prioritaire)" : "");
        uilog(TK_PAX, m.t_event, "\"k\":\"pax\",\"flight\":\"%s\",\"transfer\":%.2f,\"escort\":%d,\"pax\":%.0f", m.name, t, escort,
              m.x[RISK_N_CONNECTING]);
        send_to(NC, o);
        job_done(TK_PAX, m.flight, m.evt, m.t_recv, m.t_pop);
    }
}

/* ================================================================== NOEUD A : vols, portes, bus, pilote */
/* --- GateManager (moniteur, M4) : seul A modifie l'etat des portes --- */
static struct {
    int exists[NGATES], up[NGATES], owner[NGATES];
    double dist[NGATES];
    sem_t free_count;             /* jetons = portes libres et disponibles */
    pthread_mutex_t mx;           /* rend "chercher + marquer" indivisible */
    int double_alloc, sem_waits, sem_timeouts, sem_init_val, sem_min;
    double max_wait_ms;
} gm;
static int gm_semval(void) { int v = 0; sem_getvalue(&gm.free_count, &v); return v; }

static int gm_reserve(int flight, double *waited_ms)
{
    int64_t t0 = now_ns();
    if (!g_nosync) {
        if (sem_trywait(&gm.free_count) != 0) {                /* aucune porte libre : attente bornee */
            struct timespec dl = deadline_rt(SEM_WAIT_MS);
            pthread_mutex_lock(&gm.mx); gm.sem_waits++; pthread_mutex_unlock(&gm.mx);
            int rc;
            while ((rc = sem_timedwait(&gm.free_count, &dl)) != 0 && errno == EINTR) { }
            if (rc != 0) {
                pthread_mutex_lock(&gm.mx); gm.sem_timeouts++; pthread_mutex_unlock(&gm.mx);
                *waited_ms = (now_ns() - t0) / 1e6;
                return -1;
            }
        }
        pthread_mutex_lock(&gm.mx);
    }
    int g = -1;
    for (int k = 0; k < NGATES; k++) if (gm.exists[k] && gm.up[k] && gm.owner[k] < 0) { g = k; break; }
    /* consultation de la base des portes : attente BLOQUANTE (comme une entree-sortie), donc un autre thread peut
     * s'executer pendant ce temps, quel que soit le nombre de coeurs. Sans mutex, c'est la fenetre de conflit (M4). */
    struct timespec ts = { 0, GATE_SEARCH_US * 1000L };
    nanosleep(&ts, NULL);
    if (g >= 0) {
        if (gm.owner[g] >= 0) gm.double_alloc++;               /* deja prise entre-temps : incoherence */
        gm.owner[g] = flight;
    }
    *waited_ms = (now_ns() - t0) / 1e6;
    if (*waited_ms > gm.max_wait_ms) gm.max_wait_ms = *waited_ms;
    if (!g_nosync) {
        int v = gm_semval();
        if (v < gm.sem_min) gm.sem_min = v;
        pthread_mutex_unlock(&gm.mx);
    }
    return g;
}
static int gm_set_unavailable(int g)                            /* retourne le vol qui perd sa porte, ou -1 */
{
    int lost = -1;
    if (!g_nosync) pthread_mutex_lock(&gm.mx);
    if (g >= 0 && g < NGATES && gm.exists[g] && gm.up[g]) {
        gm.up[g] = 0;
        if (gm.owner[g] < 0) { if (!g_nosync) sem_trywait(&gm.free_count); }   /* une porte libre de moins */
        else { lost = gm.owner[g]; gm.owner[g] = -1; }
    }
    if (!g_nosync) pthread_mutex_unlock(&gm.mx);
    return lost;
}
static void gm_repair(int g)
{
    if (!g_nosync) pthread_mutex_lock(&gm.mx);
    if (g >= 0 && g < NGATES && gm.exists[g] && !gm.up[g]) {
        gm.up[g] = 1;
        if (gm.owner[g] < 0 && !g_nosync) sem_post(&gm.free_count);
    }
    if (!g_nosync) pthread_mutex_unlock(&gm.mx);
}
static int gm_check(int *nfree, int *semval)
{
    pthread_mutex_lock(&gm.mx);
    int n = 0;
    for (int k = 0; k < NGATES; k++) if (gm.exists[k] && gm.up[k] && gm.owner[k] < 0) n++;
    int v = gm_semval();
    pthread_mutex_unlock(&gm.mx);
    *nfree = n; *semval = v;
    return g_nosync ? gm.double_alloc == 0 : (n == v && gm.double_alloc == 0);
}

/* --- bus : semaphore compteur (M4) --- */
static struct {
    int n, owner[NBUS_MAX], in_service, max_in_service, refused;
    sem_t sem;
    pthread_mutex_t mx;
} bus;
static int bus_reserve(int flight)
{
    if (!g_nosync && sem_trywait(&bus.sem) != 0) {             /* plus de bus : refus immediat (M4) */
        pthread_mutex_lock(&bus.mx); bus.refused++; pthread_mutex_unlock(&bus.mx);
        return -1;
    }
    if (!g_nosync) pthread_mutex_lock(&bus.mx);
    int b = -1;
    for (int k = 0; k < bus.n; k++) if (bus.owner[k] < 0) { b = k; break; }
    busy_us(50);
    if (b >= 0) { bus.owner[b] = flight; bus.in_service++; if (bus.in_service > bus.max_in_service) bus.max_in_service = bus.in_service; }
    else bus.refused++;
    if (!g_nosync) pthread_mutex_unlock(&bus.mx);
    return b;
}

/* --- vols --- */
typedef struct {
    char name[8];
    int sched_min, pax, conn, conn_min, gate, delay, cls, gate_lost;
    double dist, risk, transfer;
} flight_t;
static flight_t FL[MAXF];
static int NF;
static pthread_mutex_t fl_mx;

static void flight_features(const flight_t *f, int gate_changed, double x[RISK_N_FEATURES])
{
    int nb = 0;
    sem_getvalue(&bus.sem, &nb);
    x[RISK_DELAY] = f->delay;
    x[RISK_N_CONNECTING] = f->conn;
    x[RISK_TIME_REMAINING] = f->conn_min - f->sched_min;   /* temps prevu entre l'arrivee et la correspondance */
    x[RISK_GATE_DISTANCE] = f->dist;
    x[RISK_SECURITY_QUEUE] = QUEUE_BASE;                   /* B remplace par la file connue */
    x[RISK_SECURITY_RATE] = RATE_BASE;
    x[RISK_BUSES_AVAILABLE] = nb;
    x[RISK_GATE_CHANGED] = gate_changed;
    x[RISK_ESTIMATED_TRANSFER] = 6;                        /* transfert estime a file normale (profil M6) */
}

/* --- evenements du scenario --- */
enum { EV_DELAY = 1, EV_GATE_DOWN, EV_GATE_UP, EV_QUEUE, EV_END };
typedef struct { double t_min; int kind, arg, val; } sev_t;
#define MAXEV 64
static struct {
    pthread_mutex_t mx;
    int n;
    struct { int kind, arg, val; int64_t t_event, t_rt; char desc[64];
             int ndec; int64_t first_dec, last_dec; int budget_first, budget_last; double sim_s; } e[MAXEV + MAXF];
} EV = { .mx = PTHREAD_MUTEX_INITIALIZER };

/* feed de T1 : retards recus du monde exterieur, lus a chaque periode */
static struct { pthread_mutex_t mx; int n; struct { int flight, delay, evt; int64_t t_event; } d[MAXF * 2]; } FEED;
static inbox_t q_gate;                                     /* alertes de porte -> T_gate */

/* --- etat cote A : decisions recues --- */
static struct {
    pthread_mutex_t mx; pthread_cond_t cv;
    int64_t last_dec_t;
    int ndec;
    struct { int have, version, gate, bus, cls, escort; double risk, transfer, overtaken; int64_t t, t_event; int budget, evt; } last[MAXF];
    int64_t first_dec[MAXF];
    int state_done, state_n, state_mismatch, bus_mismatch;
} RA = { .mx = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };

static void state_rep_store(const msg_t *m)
{
    pthread_mutex_lock(&RA.mx);
    if (m->flight < 0) RA.state_done = 1;
    else if (m->flight < MAXF) {
        RA.state_n++;
        pthread_mutex_lock(&gm.mx);
        int ok = m->gate < 0 ? 1 : (m->gate < NGATES && gm.owner[m->gate] == m->flight);
        pthread_mutex_unlock(&gm.mx);
        if (!ok) RA.state_mismatch++;
        if (m->bus >= 0 && (m->bus >= bus.n || bus.owner[m->bus] != m->flight)) RA.bus_mismatch++;
    }
    pthread_cond_broadcast(&RA.cv);
    pthread_mutex_unlock(&RA.mx);
}

static void on_link_lost(int src)
{
    if (src < 0 || src >= NNODES) src = 0;
    if (g_self == NA) {
        fprintf(stderr, "[A] lien avec %c rompu : le noeud %s ne repond plus\n", NODE_CH[src], NODE_NAME[src]);
        atomic_store(&g_peer_lost, 1);
        pthread_mutex_lock(&RA.mx); pthread_cond_broadcast(&RA.cv); pthread_mutex_unlock(&RA.mx);
        pthread_mutex_lock(&S.mx); pthread_cond_broadcast(&S.cv); pthread_mutex_unlock(&S.mx);
    } else if (src == NA) {
        fprintf(stderr, "[%c] lien avec A rompu : arret du noeud\n", NODE_CH[g_self]);
        msg_t s = mk(M_SHUTDOWN, NULL);
        s.t_recv = now_ns();
        inbox_push(&g_in, &s);
        atomic_store(&g_stopping, 1);
    }
}

/* --- T1 : surveillance des vols (periodique, 100 ms) --- */
static void *thread_T1(void *a)
{
    (void)a;
    set_task_prio(TK_T1);
    int64_t period = (int64_t)(TASK[TK_T1].T_ms * 1e6), next = g_t0_mono + T1_PHASE_NS;
    while (!atomic_load(&g_stopping)) {
        sleep_until(next);
        if (atomic_load(&g_stopping)) break;
        int64_t act = next, start = now_ns();
        busy_us((long)(TASK[TK_T1].C_ms * 1000));               /* lecture du tableau des vols (C simule) */
        pthread_mutex_lock(&FEED.mx);
        int n = FEED.n;
        typeof(FEED.d[0]) d[MAXF * 2];
        memcpy(d, FEED.d, (size_t)n * sizeof d[0]);
        FEED.n = 0;
        pthread_mutex_unlock(&FEED.mx);
        int evt = -1;
        for (int i = 0; i < n; i++) {
            int f = d[i].flight;
            msg_t o = mk(M_FLIGHT_EVENT, NULL);
            o.t_event = d[i].t_event; o.evt = d[i].evt; o.task = TK_T1; o.budget_ms = (int)TASK[TK_T1].D_ms;
            pthread_mutex_lock(&fl_mx);
            FL[f].delay = d[i].delay;
            double fx[RISK_N_FEATURES];
            flight_features(&FL[f], FL[f].gate_lost, fx);         /* porte deja perdue : changement de porte */
            memcpy(o.x, fx, sizeof fx);
            memcpy(o.name, FL[f].name, sizeof o.name);
            pthread_mutex_unlock(&fl_mx);
            o.flight = f; o.gate = (int16_t)FL[f].gate;
            evt = d[i].evt;
            busy_us(20);
            dlog(TK_T1, d[i].t_event, "retard de %s detecte : +%d min (arrivee %02d:%02d) -> FLIGHT_EVENT vers B", o.name,
                 d[i].delay, (FL[f].sched_min + d[i].delay) / 60, (FL[f].sched_min + d[i].delay) % 60);
            send_to(NB, o);
        }
        if (n && g_load_mode) elog(TK_T1, d[0].t_event, "%d retard(s) detecte(s) -> %d FLIGHT_EVENT vers B", n, n);
        job_done(TK_T1, n == 1 ? d[0].flight : -1, evt, act, start);
        next += period;
        int64_t t = now_ns();
        while (next < t) next += period;
    }
    return NULL;
}

/* --- T_gate : alerte porte (sporadique, D = 50 ms) --- */
static void *thread_gate(void *a)
{
    (void)a;
    set_task_prio(TK_GATE);
    for (;;) {
        msg_t m;
        inbox_pop(&q_gate, &m);
        if (m.type == M_SHUTDOWN) break;
        busy_us((long)(TASK[TK_GATE].C_ms * 1000));
        char gb[16];
        int g = m.gate;
        if (m.value > 0) {                                    /* reparation */
            gm_repair(g);
            dlog(TK_GATE, m.t_event, "porte %s reparee -> GateManager (semaphore = %d)", gate_name(g, gb), gm_semval());
            uilog(TK_GATE, m.t_event, "\"k\":\"gate_up\",\"gate\":\"%s\",\"sem\":%d", gate_name(g, gb), gm_semval());
        } else {
            int f = gm_set_unavailable(g);
            uilog(TK_GATE, m.t_event, "\"k\":\"gate_down\",\"gate\":\"%s\",\"flight\":\"%s\",\"sem\":%d", gate_name(g, gb),
                  f >= 0 ? FL[f].name : "", gm_semval());
            if (f < 0) dlog(TK_GATE, m.t_event, "porte %s indisponible (aucun vol) -> GateManager (semaphore = %d)", gate_name(g, gb), gm_semval());
            else {
                msg_t al = mk(M_GATE_ALERT, NULL);
                al.t_event = m.t_event; al.evt = m.evt; al.task = TK_GATE; al.budget_ms = (int)TASK[TK_GATE].D_ms;
                al.flight = f; al.value2 = g;
                msg_t fe = al;
                fe.type = M_FLIGHT_EVENT; fe.flags = F_GATECHG;
                pthread_mutex_lock(&fl_mx);
                FL[f].gate = -1; FL[f].gate_lost = 1;
                al.cls = (uint8_t)(FL[f].cls > 0 ? FL[f].cls : 1);   /* une porte perdue est au moins "a surveiller" */
                al.risk = FL[f].risk;
                memcpy(al.name, FL[f].name, sizeof al.name);
                double fx[RISK_N_FEATURES];
                flight_features(&FL[f], 1, fx);
                memcpy(fe.x, fx, sizeof fx);
                memcpy(fe.name, FL[f].name, sizeof fe.name);
                pthread_mutex_unlock(&fl_mx);
                dlog(TK_GATE, m.t_event, "porte %s indisponible : %s perd sa porte -> GATE_ALERT vers C + mise a jour IA vers B",
                     gate_name(g, gb), al.name);
                send_to(NC, al);
                send_to(NB, fe);
            }
        }
        job_done(TK_GATE, -1, m.evt, m.t_recv, m.t_pop);
    }
    return NULL;
}

/* --- T4a / T4b : reservations (porte, bus) et enregistrement des decisions --- */
static void record_decision(const msg_t *m)
{
    int f = m->flight;
    if (f < 0 || f >= MAXF) return;
    int64_t t = m->t_recv;
    pthread_mutex_lock(&RA.mx);
    RA.last[f].have = 1; RA.last[f].version = m->version; RA.last[f].gate = m->gate; RA.last[f].bus = m->bus;
    RA.last[f].cls = m->cls; RA.last[f].escort = (m->flags & F_ESCORT) != 0; RA.last[f].risk = m->risk;
    RA.last[f].transfer = m->value; RA.last[f].overtaken = m->value2; RA.last[f].t = t; RA.last[f].t_event = m->t_event;
    RA.last[f].budget = m->budget_ms; RA.last[f].evt = m->evt;
    if (!RA.first_dec[f]) RA.first_dec[f] = t;
    RA.ndec++; RA.last_dec_t = t;
    pthread_cond_broadcast(&RA.cv);
    pthread_mutex_unlock(&RA.mx);
    pthread_mutex_lock(&EV.mx);
    if (m->evt >= 0 && m->evt < EV.n) {
        typeof(EV.e[0]) *e = &EV.e[m->evt];
        if (!e->ndec || t < e->first_dec) { e->first_dec = t; e->budget_first = m->budget_ms; }
        if (!e->ndec || t > e->last_dec) { e->last_dec = t; e->budget_last = m->budget_ms; }
        e->ndec++;
    }
    pthread_mutex_unlock(&EV.mx);
    pthread_mutex_lock(&fl_mx);
    FL[f].cls = m->cls; FL[f].risk = m->risk; FL[f].transfer = m->value;
    pthread_mutex_unlock(&fl_mx);
}
static void *thread_T4x(void *a)
{
    int task = (int)(intptr_t)a;
    set_task_prio(task);
    for (;;) {
        msg_t m;
        inbox_pop(&g_in, &m);
        trace_add(&m);
        if (m.type == M_SHUTDOWN) break;
        char gb[16];
        switch (m.type) {
        case M_GATE_REQ: {
            busy_us((long)(TASK[task].C_ms * 1000) - GATE_SEARCH_US);
            int v0 = gm_semval();
            double waited;
            int g = gm_reserve(m.flight, &waited);
            if (g >= 0) { pthread_mutex_lock(&fl_mx); FL[m.flight].gate = g; pthread_mutex_unlock(&fl_mx); }
            msg_t o = fwd(M_GATE_ASSIGNED, &m, task);
            o.gate = (int16_t)g; o.value = waited;
            dlog(task, m.t_event, "GateManager : %s pour %s (classe %d, semaphore %d -> %d, attente %.3f ms%s)",
                 g >= 0 ? gate_name(g, gb) : "AUCUNE porte", m.name, m.cls, v0, gm_semval(), waited,
                 g < 0 ? ", delai de 80 ms depasse" : "");
            uilog(task, m.t_event, "\"k\":\"gate_res\",\"gate\":\"%s\",\"flight\":\"%s\",\"sem\":%d,\"wait_ms\":%.3f",
                  g >= 0 ? gate_name(g, gb) : "", m.name, gm_semval(), waited);
            send_to(NC, o);
            break;
        }
        case M_BUS_REQ: {
            busy_us((long)(TASK[task].C_ms * 1000));
            int v0 = 0; sem_getvalue(&bus.sem, &v0);
            int b = bus_reserve(m.flight);
            msg_t o = fwd(M_BUS_ASSIGNED, &m, task);
            o.bus = (int16_t)b;
            int v1 = 0; sem_getvalue(&bus.sem, &v1);
            if (b >= 0) dlog(task, m.t_event, "bus B%d reserve pour %s (semaphore des bus %d -> %d)", b + 1, m.name, v0, v1);
            else dlog(task, m.t_event, "aucun bus libre pour %s (semaphore des bus = 0) : refus immediat", m.name);
            uilog(task, m.t_event, "\"k\":\"bus_res\",\"bus\":%d,\"flight\":\"%s\",\"sem\":%d", b >= 0 ? b + 1 : 0, m.name, v1);
            send_to(NC, o);
            break;
        }
        case M_DECISION: {
            busy_us(100);
            record_decision(&m);
            char bb[24];
            if (m.bus >= 0) snprintf(bb, sizeof bb, "bus B%d dedie", m.bus + 1); else snprintf(bb, sizeof bb, "sans bus");
            dlog(task, m.t_event, ">>> DECISION v%d %s : porte %s, %s, %s | risque %.1f %% (%s) | budget %d ms", m.version,
                 m.name, gate_name(m.gate, gb), bb, (m.flags & F_ESCORT) ? "accompagnement prioritaire" : "sans accompagnement",
                 100 * m.risk, CLS_NAME[m.cls < 3 ? m.cls : 0], m.budget_ms);
            uilog(task, m.t_event, "\"k\":\"decision\",\"flight\":\"%s\",\"v\":%d,\"gate\":\"%s\",\"bus\":%d,\"escort\":%d,"
                  "\"risk\":%.4f,\"cls\":%d,\"transfer\":%.2f,\"lat_ms\":%.3f,\"budget\":%d,\"evt\":%d", m.name, m.version,
                  m.gate >= 0 ? gate_name(m.gate, gb) : "", m.bus >= 0 ? m.bus + 1 : 0, (m.flags & F_ESCORT) != 0, m.risk, m.cls,
                  m.value, (m.t_recv - m.t_event) / 1e6, m.budget_ms, m.evt);
            break;
        }
        default:
            continue;
        }
        job_done(task, m.flight, m.evt, m.t_recv, m.t_pop);
    }
    return NULL;
}

/* --- GEN : evenements exterieurs --- */
static const char *g_scenario = "enonce";
static int g_p_delay = 20, g_p_gate = 12, g_p_queue = 120;
static sev_t SCN[MAXEV];
static int NSCN;
static atomic_int g_gen_done;

static int find_flight(const char *name)
{
    for (int f = 0; f < NF; f++) if (!strcasecmp(FL[f].name, name)) return f;
    return -1;
}
static int inject(int kind, int arg, int val)                  /* retourne l'indice de l'evenement */
{
    int64_t t = now_ns();
    char gb[16];
    pthread_mutex_lock(&EV.mx);
    if (EV.n >= MAXEV + MAXF) { pthread_mutex_unlock(&EV.mx); return -1; }
    int e = EV.n++;
    EV.e[e].kind = kind; EV.e[e].arg = arg; EV.e[e].val = val; EV.e[e].t_event = t; EV.e[e].t_rt = now_rt();
    EV.e[e].sim_s = sim_of_rt(EV.e[e].t_rt); EV.e[e].ndec = 0;
    switch (kind) {
    case EV_DELAY:     snprintf(EV.e[e].desc, 64, "retard %s +%d min", FL[arg].name, val); break;
    case EV_GATE_DOWN: snprintf(EV.e[e].desc, 64, "porte %s indisponible", gate_name(arg, gb)); break;
    case EV_GATE_UP:   snprintf(EV.e[e].desc, 64, "porte %s reparee", gate_name(arg, gb)); break;
    case EV_QUEUE:     snprintf(EV.e[e].desc, 64, "file de securite %d personnes", val); break;
    }
    pthread_mutex_unlock(&EV.mx);
    if (!g_load_mode) elog(TK_GEN, t, "EVENEMENT #%d : %s", e, EV.e[e].desc);
    uilog(TK_GEN, t, "\"k\":\"event\",\"evt\":%d,\"kind\":%d,\"desc\":\"%s\"", e, kind, EV.e[e].desc);
    switch (kind) {
    case EV_DELAY:
        pthread_mutex_lock(&FEED.mx);
        if (FEED.n < MAXF * 2) { FEED.d[FEED.n].flight = arg; FEED.d[FEED.n].delay = val; FEED.d[FEED.n].evt = e; FEED.d[FEED.n].t_event = t; FEED.n++; }
        pthread_mutex_unlock(&FEED.mx);
        break;
    case EV_GATE_DOWN: case EV_GATE_UP: {
        msg_t m = mk(kind == EV_GATE_DOWN ? M_GATE_ALERT : M_GATE_ALERT, NULL);
        m.gate = (int16_t)arg; m.value = kind == EV_GATE_UP; m.t_event = t; m.evt = e; m.t_recv = now_ns();
        inbox_push(&q_gate, &m);
        break;
    }
    case EV_QUEUE: {
        msg_t m = mk(M_SENSOR_QUEUE, NULL);
        m.value = val; m.t_event = t; m.evt = e;
        send_to(ND, m);
        break;
    }
    }
    return e;
}

static void build_scenario(void)
{
    int tu701 = find_flight("TU701"), tu702 = find_flight("TU702"), tu703 = find_flight("TU703");
    NSCN = 0;
#define EVT(t, k, a, v) (SCN[NSCN++] = (sev_t){ t, k, a, v })
    if (!strcmp(g_scenario, "normal")) {
        EVT(2.0, EV_END, 0, 0);
    } else if (!strcmp(g_scenario, "retard")) {
        EVT(0, EV_DELAY, tu701, g_p_delay);
        EVT(1.5, EV_END, 0, 0);
    } else if (!strcmp(g_scenario, "porte")) {
        EVT(0, EV_GATE_DOWN, GATE(g_p_gate), 0);
        EVT(1.0, EV_END, 0, 0);
    } else if (!strcmp(g_scenario, "simultane")) {      /* tout arrive au meme instant, deux vols perdent leur porte */
        EVT(0, EV_DELAY, tu701, g_p_delay);
        EVT(0, EV_DELAY, tu703, 20);
        EVT(0, EV_GATE_DOWN, GATE(g_p_gate), 0);
        EVT(0, EV_GATE_DOWN, GATE(20), 0);
        EVT(0, EV_QUEUE, 0, g_p_queue);
        EVT(1.5, EV_END, 0, 0);
        (void)tu702;
    } else {                                             /* "enonce" : chronologie du milestone 8 */
        EVT(0, EV_DELAY, tu701, g_p_delay);               /* 10:05 TU701 retarde */
        EVT(1, EV_GATE_DOWN, GATE(g_p_gate), 0);          /* 10:06 G12 indisponible */
        EVT(2, EV_QUEUE, 0, g_p_queue);                   /* 10:07 file de 120 personnes */
        EVT(3.5, EV_END, 0, 0);
    }
#undef EVT
}

static void *thread_gen(void *a)
{
    (void)a;
    set_task_prio(TK_GEN);
    if (!strcmp(g_scenario, "interactif")) {
        printf("\nMode interactif. Commandes : retard <vol> <min> | panne <porte> | reparation <porte> | file <n> | fin\n"
               "Exemple : retard TU701 25   panne G12   file 150\n\n");
        fflush(stdout);
        char line[128];
        while (!atomic_load(&g_stopping) && fgets(line, sizeof line, stdin)) {
            char cmd[32] = "", a1[32] = "";
            int v = 0;
            int n = sscanf(line, "%31s %31s %d", cmd, a1, &v);
            if (n <= 0) continue;
            for (char *c = cmd; *c; c++) *c = (char)tolower((unsigned char)*c);
            int g = (toupper((unsigned char)a1[0]) == 'G') ? atoi(a1 + 1) : atoi(a1);
            if (!strcmp(cmd, "fin") || !strcmp(cmd, "quit")) break;
            else if (!strcmp(cmd, "retard") && n == 3) {
                int f = find_flight(a1);
                if (f < 0) printf("vol inconnu : %s (TU701, TU702, TU703)\n", a1); else inject(EV_DELAY, f, v);
            } else if (!strcmp(cmd, "panne") && n >= 2 && g >= 10 && g < 10 + NGATES) inject(EV_GATE_DOWN, GATE(g), 0);
            else if ((!strcmp(cmd, "reparation") || !strcmp(cmd, "repare")) && n >= 2 && g >= 10 && g < 10 + NGATES) inject(EV_GATE_UP, GATE(g), 0);
            else if (!strcmp(cmd, "file") && n >= 2) inject(EV_QUEUE, 0, atoi(a1));
            else printf("commande non reconnue : %s", line);
            fflush(stdout);
        }
        sleep_ms(g_speed_ms);              /* laisse la file (T2, periode 500 ms) etre detectee */
    } else {
        for (int i = 0; i < NSCN && !atomic_load(&g_stopping); i++) {
            sleep_until(g_t0_mono + (int64_t)(SCN[i].t_min * g_speed_ms * 1e6));
            if (SCN[i].kind == EV_END) break;
            inject(SCN[i].kind, SCN[i].arg, SCN[i].val);
        }
    }
    atomic_store(&g_gen_done, 1);
    return NULL;
}

/* --- initialisation de l'aeroport --- */
static void airport_demo(void)
{
    /* milestone 4 : 5 portes, 5 bus ; TU701 a G12, TU702 a G20, TU703 a G22 ; G15 et G18 libres */
    static const struct { const char *n; int sched, conn_at, gate; double dist; } P[3] = {
        { "TU701", 10 * 60 + 20, 11 * 60 + 15, 12, 450 },   /* enonce : arrivee 10:20, correspondance 11:15 */
        { "TU702", 10 * 60 + 25, 11 * 60 + 32, 20, 450 },
        { "TU703", 10 * 60 + 30, 11 * 60 + 30, 22, 450 },
    };
    memset(&gm.exists, 0, sizeof gm.exists);
    for (int k = 0; k < NGATES; k++) { gm.up[k] = 1; gm.owner[k] = -1; }
    int gates[] = { 12, 15, 18, 20, 22 };
    for (int i = 0; i < 5; i++) gm.exists[GATE(gates[i])] = 1;
    NF = 3;
    for (int f = 0; f < NF; f++) {
        memset(&FL[f], 0, sizeof FL[f]);
        snprintf(FL[f].name, sizeof FL[f].name, "%s", P[f].n);
        FL[f].sched_min = P[f].sched; FL[f].conn_min = P[f].conn_at; FL[f].pax = 240; FL[f].conn = 35;
        FL[f].gate = GATE(P[f].gate); FL[f].dist = P[f].dist;
        gm.owner[GATE(P[f].gate)] = f;
    }
    bus.n = 5;
}
static void airport_load(int N)
{
    /* surcharge : 40 portes, les 24 premiers vols en occupent une, 16 libres ; 10 bus */
    for (int k = 0; k < NGATES; k++) { gm.exists[k] = 1; gm.up[k] = 1; gm.owner[k] = -1; }
    static const int REM[3] = { 67, 60, 55 };            /* faible / a surveiller / critique (profils M6) */
    NF = N;
    for (int f = 0; f < NF; f++) {
        memset(&FL[f], 0, sizeof FL[f]);
        snprintf(FL[f].name, sizeof FL[f].name, "V%03d", (f + 1) % 1000);
        FL[f].sched_min = 10 * 60 + 20; FL[f].conn_min = FL[f].sched_min + REM[f % 3];
        FL[f].pax = 180; FL[f].conn = 35; FL[f].dist = 450;
        FL[f].gate = f < 24 ? f : -1;
        if (f < 24) gm.owner[f] = f;
    }
    bus.n = 10;
}
static void resources_reset(void)
{
    pthread_mutex_lock(&gm.mx);
    int nfree = 0;
    for (int k = 0; k < NGATES; k++) if (gm.exists[k] && gm.up[k] && gm.owner[k] < 0) nfree++;
    while (sem_trywait(&gm.free_count) == 0) { }
    for (int k = 0; k < nfree; k++) sem_post(&gm.free_count);
    gm.double_alloc = gm.sem_waits = gm.sem_timeouts = 0; gm.max_wait_ms = 0;
    gm.sem_init_val = nfree; gm.sem_min = nfree;
    pthread_mutex_unlock(&gm.mx);
    pthread_mutex_lock(&bus.mx);
    for (int k = 0; k < NBUS_MAX; k++) bus.owner[k] = -1;
    while (sem_trywait(&bus.sem) == 0) { }
    for (int k = 0; k < bus.n; k++) sem_post(&bus.sem);
    bus.in_service = bus.max_in_service = bus.refused = 0;
    pthread_mutex_unlock(&bus.mx);
}

/* --- attentes du pilote --- */
static void wait_quiet(int quiet_ms, int min_ms, int max_ms)   /* plus aucune decision pendant quiet_ms */
{
    int64_t t_start = now_ns();
    for (;;) {
        sleep_ms(20);
        if (atomic_load(&g_peer_lost)) return;
        int64_t t = now_ns();
        pthread_mutex_lock(&RA.mx);
        int64_t last = RA.last_dec_t;
        pthread_mutex_unlock(&RA.mx);
        double since_start = (t - t_start) / 1e6, since_dec = last ? (t - last) / 1e6 : since_start;
        if (since_start >= max_ms) return;
        if (since_start >= min_ms && since_dec >= quiet_ms) return;
    }
}
static int collect_stats(void)
{
    pthread_mutex_lock(&S.mx);
    memset(S.st, 0, sizeof S.st);
    memset(S.wmean, 0, sizeof S.wmean); memset(S.wmax, 0, sizeof S.wmax); memset(S.wn, 0, sizeof S.wn);
    S.stats_done = 0;
    pthread_mutex_unlock(&S.mx);
    for (int j = NB; j < NNODES; j++) { msg_t q = mk(M_STATS_REQ, NULL); send_to(j, q); }
    /* statistiques locales de A */
    tstat_t loc[NTASK];
    pthread_mutex_lock(&g_job_mx); memcpy(loc, g_stat, sizeof loc); pthread_mutex_unlock(&g_job_mx);
    for (int t = 0; t < NTASK; t++) {
        if (!loc[t].n) continue;
        msg_t r = mk(M_STATS_REP, NULL);
        r.task = (uint8_t)t; r.x[0] = loc[t].n; r.x[1] = loc[t].sumC / loc[t].n; r.x[2] = loc[t].maxC;
        r.x[3] = loc[t].sumR / loc[t].n; r.x[4] = loc[t].maxR; r.x[5] = loc[t].miss;
        stats_store(&r, NA);
    }
    msg_t end = mk(M_STATS_REP, NULL); end.task = 255; end.x[0] = atomic_load(&g_rt_ok); end.x[1] = atomic_load(&g_rt_fail);
    stats_store(&end, NA);
    struct timespec dl = deadline_rt(2000);
    int ok = 1;
    pthread_mutex_lock(&S.mx);
    while (S.stats_done < NNODES && ok)
        if (atomic_load(&g_peer_lost) || pthread_cond_timedwait(&S.cv, &S.mx, &dl) == ETIMEDOUT) ok = 0;
    pthread_mutex_unlock(&S.mx);
    return ok;
}

/* --- affichages du bilan --- */
static void print_task_table_header(void)
{
    printf("\nTaches temps reel (parametres du rapport, tableau 1.21) et priorites calculees par Deadline Monotonic :\n");
    printf("  tache   noeud  type         T/MIT   D       C       criticite  priorite SCHED_FIFO   role\n");
    printf("  ------  -----  -----------  ------  ------  ------  ---------  -------------------  ------------------------------\n");
    int order[NTASK], n = 0;
    order[n++] = TK_GEN; order[n++] = TK_RX;
    for (int p = 99; p > 0; p--) for (int i = 0; i < NAPP; i++) if (PRIO[APP_TASKS[i]] == p) order[n++] = APP_TASKS[i];
    order[n++] = TK_LOG;
    for (int i = 0; i < n; i++) {
        const task_t *t = &TASK[order[i]];
        char T[16] = "-", D[16] = "-", C[16] = "-", P[24];
        if (t->T_ms > 0) snprintf(T, sizeof T, "%.0f ms", t->T_ms);
        if (t->D_ms > 0) snprintf(D, sizeof D, "%.0f ms", t->D_ms);
        if (t->C_ms > 0) snprintf(C, sizeof C, "%.1f ms", t->C_ms);
        if (order[i] == TK_LOG) snprintf(P, sizeof P, "SCHED_OTHER");
        else snprintf(P, sizeof P, "%d", PRIO[order[i]]);
        printf("  %-6s  %-5s  %-11s  %-6s  %-6s  %-6s  %-9s  %-19s  %s\n", t->name, t->node < 0 ? "tous" : (char[]){ NODE_CH[t->node], 0 },
               t->type, T, D, C, t->crit, P, t->role);
    }
    printf("  (GEN simule le monde exterieur ; RX recoit les messages, tache tres courte placee au-dessus ; T_log ecrit le journal\n"
           "   en tache differee pour ne jamais retarder une tache temps reel. A deadline egale : T1 avant T4, comme au M5.)\n");
}
static void print_stats_table(void)
{
    printf("\nTemps de reponse de toutes les taches (R = fin - activation, C = fin - debut ; tous les noeuds) :\n");
    printf("  tache   noeud  prio  D (ms)   jobs   C moy (ms)  C max (ms)  R moy (ms)  R max (ms)  R max / D   deadlines manquees\n");
    for (int p = 99; p > 0; p--)
        for (int i = 0; i < NAPP; i++) {
            int t = APP_TASKS[i];
            if (PRIO[t] != p || t == TK_T4B) continue;
            rstat_t s = S.st[t];
            if (t == TK_T4A && S.st[TK_T4B].have) {               /* T4a et T4b : meme tache, deux threads */
                rstat_t b = S.st[TK_T4B];
                double n0 = s.have ? s.n : 0, n1 = b.n;
                s.meanC = (s.meanC * n0 + b.meanC * n1) / (n0 + n1); s.meanR = (s.meanR * n0 + b.meanR * n1) / (n0 + n1);
                if (b.maxC > s.maxC) s.maxC = b.maxC;
                if (b.maxR > s.maxR) s.maxR = b.maxR;
                s.n = (long)(n0 + n1); s.miss += b.miss; s.have = 1;
            }
            const char *nm = t == TK_T4A ? "T4a/b" : TASK[t].name;
            if (!s.have) { printf("  %-6s  %c      %2d    %5.0f   %5d   (aucune activation)\n", nm, NODE_CH[TASK[t].node], PRIO[t], TASK[t].D_ms, 0); continue; }
            printf("  %-6s  %c      %2d    %5.0f   %5ld   %9.3f   %9.3f   %9.3f   %9.3f   %6.1f %%   %ld %s\n", nm, NODE_CH[TASK[t].node],
                   PRIO[t], TASK[t].D_ms, s.n, s.meanC, s.maxC, s.meanR, s.maxR, 100 * s.maxR / TASK[t].D_ms, s.miss,
                   s.miss ? "<--" : "");
        }
}

static void merge_chronology(int console);
/* --- bilan d'un scenario de demonstration --- */
static void report_demo(int stats_ok)
{
    char sb[24], sb2[24], gb[16];
    printf("\n==================================================================================================\n");
    printf(" BILAN DU SCENARIO \"%s\"%s\n", g_scenario, g_nosync ? "   [MODE SANS SYNCHRONISATION : demonstration d'erreur]" : "");
    printf("==================================================================================================\n");
    if (g_local) merge_chronology(1);

    /* 1. decision finale */
    printf("\nDecision finale par vol :\n");
    int nd = 0, crit = -1;
    pthread_mutex_lock(&RA.mx);
    for (int f = 0; f < NF; f++) {
        if (!RA.last[f].have) continue;
        nd++;
        if (crit < 0 || RA.last[f].risk > RA.last[crit].risk) crit = f;
        char bb[24];
        if (RA.last[f].bus >= 0) snprintf(bb, sizeof bb, "bus B%d dedie", RA.last[f].bus + 1); else snprintf(bb, sizeof bb, "sans bus");
        char tb[32];
        if (RA.last[f].transfer > 0) snprintf(tb, sizeof tb, "transfert %4.1f min", RA.last[f].transfer);
        else snprintf(tb, sizeof tb, "pas de suivi passagers");
        printf("  %-6s risque %5.1f %% (%-12s)  porte %-6s  %-13s  %-27s  %s  (%d version%s)\n", FL[f].name,
               100 * RA.last[f].risk, CLS_NAME[RA.last[f].cls], gate_name(RA.last[f].gate, gb), bb,
               RA.last[f].escort ? "accompagnement prioritaire" : "sans accompagnement", tb,
               RA.last[f].version, RA.last[f].version > 1 ? "s" : "");
    }
    pthread_mutex_unlock(&RA.mx);
    if (!nd) printf("  aucune decision : aucun evenement ne l'a exigee (fonctionnement nominal)\n");

    /* 2. temps de reaction par evenement */
    double first_t = 0, last_t = 0;
    int64_t t_first_evt = 0, t_final = 0;
    pthread_mutex_lock(&EV.mx);
    if (EV.n) {
        printf("\nChronologie des evenements et temps de reaction (evenement -> decision recue par A, horloge de A) :\n");
        printf("  heure simulee  evenement                           -> 1re decision   derniere decision   budget de la chaine\n");
        for (int e = 0; e < EV.n; e++) {
            typeof(EV.e[0]) *v = &EV.e[e];
            if (!t_first_evt) { t_first_evt = v->t_event; first_t = v->sim_s; }
            if (v->ndec) {
                double l1 = (v->first_dec - v->t_event) / 1e6, l2 = (v->last_dec - v->t_event) / 1e6;
                printf("  %s   %-34s ->  %9.2f ms   %9.2f ms         %4d ms  %s\n", sim_str(v->sim_s, sb), v->desc, l1, l2,
                       v->budget_last, l2 <= v->budget_last ? "respecte" : "DEPASSE");
                if (v->last_dec > t_final) { t_final = v->last_dec; }
            } else {
                printf("  %s   %-34s ->  aucune decision necessaire\n", sim_str(v->sim_s, sb), v->desc);
            }
        }
        printf("  (budget = somme des deadlines des taches traversees par la chaine qui a produit la decision ;\n"
               "   l'attente du prochain reveil de T1 (100 ms) ou de T2 (500 ms) fait partie du temps mesure)\n");
    }
    pthread_mutex_unlock(&EV.mx);
    if (t_final && t_first_evt) {
        double real_ms = (t_final - t_first_evt) / 1e6;
        last_t = first_t + real_ms / g_speed_ms * 60.0;      /* 1 minute simulee = g_speed_ms ms reelles */
        printf("\n  Evenement initial (%s) -> decision finale (%s) : %.2f ms reels, soit %.1f s de temps simule.\n",
               sim_str(first_t, sb), sim_str(last_t, sb2), real_ms, real_ms / g_speed_ms * 60.0);
        printf("  Cette duree suit surtout l'arrivee des evenements eux-memes ; le temps de calcul du systeme est le temps de reaction ci-dessus.\n");
    }

    /* 3. taches */
    if (stats_ok) print_stats_table();
    else printf("\n(statistiques des taches incompletes : un noeud n'a pas repondu)\n");

    /* 4. synchronisation et coherence */
    int nfree, semv, gm_ok = gm_check(&nfree, &semv);
    printf("\nSynchronisation (M4) et coherence de l'etat reparti (M7) :\n");
    printf("  portes : semaphore free_count %d -> %d (minimum %d), portes reellement libres = %d, attentes sur le semaphore = %d,\n"
           "           delais de 80 ms depasses = %d, double attribution = %d  =>  %s\n", gm.sem_init_val, semv, gm.sem_min, nfree,
           gm.sem_waits, gm.sem_timeouts, gm.double_alloc, gm_ok ? "COHERENT" : "INCOHERENT");
    int bv = 0; sem_getvalue(&bus.sem, &bv);
    printf("  bus    : semaphore des bus %d -> %d, bus en service au maximum = %d / %d, refus = %d  =>  %s\n", bus.n, bv,
           bus.max_in_service, bus.n, bus.refused, bus.max_in_service <= bus.n ? "COHERENT" : "INCOHERENT");
    pthread_mutex_lock(&RA.mx);
    int coh = RA.state_done && RA.state_mismatch == 0 && RA.bus_mismatch == 0;
    printf("  vue de C comparee au GateManager et aux bus de A : %d vol(s), %d divergence(s) porte, %d divergence(s) bus  =>  %s\n",
           RA.state_n, RA.state_mismatch, RA.bus_mismatch, RA.state_done ? (coh ? "COHERENT" : "INCOHERENT") : "C n'a pas repondu");
    pthread_mutex_unlock(&RA.mx);
    printf("  messages : erreurs de sequence = %d (A) ; ordonnancement SCHED_FIFO : A %s, B %s, C %s, D %s\n", atomic_load(&g_seq_err),
           S.rt_ok[NA] ? "actif" : "inactif", S.rt_ok[NB] ? "actif" : "inactif", S.rt_ok[NC] ? "actif" : "inactif",
           S.rt_ok[ND] ? "actif" : "inactif");

    /* 5. reponses aux questions de la demonstration */
    printf("\nReponses aux questions de la demonstration (calculees a partir de cette execution) :\n");
    if (crit >= 0 && RA.last[crit].cls == 2)
        printf("  * Quel vol etait critique ? %s : risque %.1f %% (seuil critique 70 %%), %d passagers en correspondance.\n",
               FL[crit].name, 100 * RA.last[crit].risk, FL[crit].conn);
    else if (crit >= 0)
        printf("  * Quel vol etait critique ? Aucun n'a atteint le seuil de 70 %% ; le plus risque est %s (%.1f %%).\n",
               FL[crit].name, 100 * RA.last[crit].risk);
    else
        printf("  * Quel vol etait critique ? Aucun : aucun evenement n'a necessite de decision.\n");
    rstat_t sg = S.st[TK_GATE], s4 = S.st[TK_T4];
    printf("  * Quelle tache etait la plus critique et quelle etait sa deadline ? T_gate (alerte porte) : D = 50 ms, la plus courte,\n"
           "    donc la priorite la plus haute par Deadline Monotonic (%d). %s\n", PRIO[TK_GATE],
           sg.have ? "" : "(pas de panne de porte dans ce scenario)");
    if (sg.have) printf("    Temps de reponse mesure : %.3f ms au maximum (%.1f %% de sa deadline).\n", sg.maxR, 100 * sg.maxR / 50);
    printf("  * Pourquoi une tache a-t-elle ete executee avant une autre ?\n"
           "    - entre threads : priorite fixe par deadline (T_gate %d > T1 %d > T4 %d > T3 %d > T2 %d), preemption SCHED_FIFO ;\n",
           PRIO[TK_GATE], PRIO[TK_T1], PRIO[TK_T4], PRIO[TK_T3], PRIO[TK_T2]);
    int ov_f = -1; double ov = 0;
    pthread_mutex_lock(&RA.mx);
    for (int f = 0; f < NF; f++) if (RA.last[f].have && RA.last[f].overtaken > ov) { ov = RA.last[f].overtaken; ov_f = f; }
    pthread_mutex_unlock(&RA.mx);
    if (ov_f >= 0)
        printf("    - dans la file de C : l'IA a fait passer une demande de %s (classe %d) avant %.0f demande(s) arrivee(s) plus tot.\n",
               FL[ov_f].name, RA.last[ov_f].cls, ov);
    else
        printf("    - dans la file de C : la file etait vide a chaque decision, la priorite IA n'a pas eu a reordonner\n"
               "      (voir le scenario \"simultane\" ou \"surcharge\" pour un reordonnancement).\n");
    printf("  * Quelle ressource etait protegee par le semaphore ? Les portes (semaphore free_count = portes libres, + mutex a\n"
           "    heritage de priorite du GateManager pour la recherche) et les bus (semaphore des bus, %d bus).\n", bus.n);
    if (s4.have) printf("  * Quel a ete le temps de reponse ? Voir le temps de reaction par evenement ci-dessus ; T4 (decision) : R max = %.3f ms\n"
                        "    pour D = 100 ms.\n", s4.maxR);
    FILE *sf = fopen("surcharge_levels.csv", "r");
    if (sf) {
        char line[512];
        printf("  * Que se passe-t-il si le nombre d'evenements double ? (resultats de make surcharge, fichier surcharge_levels.csv)\n");
        if (fgets(line, sizeof line, sf)) { }
        while (fgets(line, sizeof line, sf)) {
            double v[24] = { 0 };
            int k = 0;
            for (char *p = line, *q; k < 24 && *p && *p != '\n'; k++, p = q + (*q == ',')) v[k] = strtod(p, &q);
            if (k < 20) continue;
            printf("      N = %3.0f vols : attente dans la file de C critiques %.1f ms / faibles %.1f ms ; reaction moyenne %.1f ms ;"
                   " jobs hors deadline %.0f ; decisions hors budget %.0f / %.0f\n", v[0], v[17], v[19], (v[3] + v[4] + v[5]) / 3, v[7], v[8], v[9]);
        }
        fclose(sf);
    } else {
        printf("  * Que se passe-t-il si le nombre d'evenements double ? Lancer  make surcharge  (N = 10 a 320, en doublant).\n");
    }
}

/* --- fichiers de resultats d'un scenario de demonstration --- */
static void write_demo_csv(void)
{
    char gb[16], sb[24];
    FILE *f = fopen_tag("events.csv");
    if (f) {
        fprintf(f, "evt,heure_simulee,evenement,t_event_ns,decisions,premiere_decision_ms,derniere_decision_ms,budget_ms,respecte\n");
        pthread_mutex_lock(&EV.mx);
        for (int e = 0; e < EV.n; e++) {
            typeof(EV.e[0]) *v = &EV.e[e];
            double l1 = v->ndec ? (v->first_dec - v->t_event) / 1e6 : -1, l2 = v->ndec ? (v->last_dec - v->t_event) / 1e6 : -1;
            fprintf(f, "%d,%s,%s,%lld,%d,%.3f,%.3f,%d,%d\n", e, sim_str(v->sim_s, sb), v->desc, (long long)v->t_event, v->ndec,
                    l1, l2, v->budget_last, v->ndec ? l2 <= v->budget_last : 1);
        }
        pthread_mutex_unlock(&EV.mx);
        fclose(f);
    }
    f = fopen_tag("decisions.csv");
    if (f) {
        fprintf(f, "vol,version,risque,classe,porte,bus,accompagnement,transfert_min,t_decision_ns,evt,budget_ms\n");
        pthread_mutex_lock(&RA.mx);
        for (int k = 0; k < NF; k++) {
            if (!RA.last[k].have) continue;
            fprintf(f, "%s,%d,%.4f,%d,%s,%d,%d,%.2f,%lld,%d,%d\n", FL[k].name, RA.last[k].version, RA.last[k].risk, RA.last[k].cls,
                    gate_name(RA.last[k].gate, gb), RA.last[k].bus >= 0 ? RA.last[k].bus + 1 : 0, RA.last[k].escort,
                    RA.last[k].transfer, (long long)RA.last[k].t, RA.last[k].evt, RA.last[k].budget);
        }
        pthread_mutex_unlock(&RA.mx);
        fclose(f);
    }
    f = fopen_tag("tasks.csv");
    if (f) {
        fprintf(f, "tache,noeud,priorite,T_ms,D_ms,C_ms,jobs,C_moy_ms,C_max_ms,R_moy_ms,R_max_ms,deadlines_manquees\n");
        for (int i = 0; i < NAPP; i++) {
            int t = APP_TASKS[i];
            rstat_t s = S.st[t];
            fprintf(f, "%s,%c,%d,%.0f,%.0f,%.1f,%ld,%.4f,%.4f,%.4f,%.4f,%ld\n", TASK[t].name, NODE_CH[TASK[t].node], PRIO[t],
                    TASK[t].T_ms, TASK[t].D_ms, TASK[t].C_ms, s.have ? s.n : 0, s.meanC, s.maxC, s.meanR, s.maxR, s.miss);
        }
        fclose(f);
    }
}

static void log_flush(void)          /* attend que T_log ait tout affiche */
{
    for (int i = 0; i < 200; i++) {
        pthread_mutex_lock(&g_log_mx);
        int n = g_log_count;
        pthread_mutex_unlock(&g_log_mx);
        if (!n) break;
        sleep_ms(5);
    }
    fflush(stdout);
}

/* ================================================================== scenario de surcharge */
static int g_levels[16] = { 10, 20, 40, 80, 160, 320 }, g_nlevels = 6;

static void reset_level(int N)
{
    g_run = N;
    pthread_mutex_lock(&fl_mx);
    airport_load(N);
    pthread_mutex_unlock(&fl_mx);
    resources_reset();
    pthread_mutex_lock(&EV.mx); EV.n = 0; pthread_mutex_unlock(&EV.mx);
    pthread_mutex_lock(&RA.mx);
    memset(RA.last, 0, sizeof RA.last); memset(RA.first_dec, 0, sizeof RA.first_dec);
    RA.ndec = 0; RA.last_dec_t = 0;
    pthread_mutex_unlock(&RA.mx);
    stats_reset();
    for (int j = NB; j < NNODES; j++) { msg_t r = mk(M_RESET, NULL); send_to(j, r); }
    sleep_ms(200);
}

static void scenario_surcharge(void)
{
    FILE *lv = fopen_tag("levels.csv"), *tk = fopen_tag("tasks.csv"), *fl = fopen_tag("flights.csv");
    if (lv) fprintf(lv, "N,evenements,duree_ms,crit_moy_ms,surv_moy_ms,faible_moy_ms,max_ms,jobs_hors_deadline,"
                        "decisions_hors_budget,vols_decides,crit_max_ms,surv_max_ms,faible_max_ms,portes_ok,bus_ok,bus_dem,coherent,"
                        "attente_C_crit_ms,attente_C_surv_ms,attente_C_faible_ms\n");
    if (tk) fprintf(tk, "N,tache,noeud,priorite,D_ms,jobs,C_moy_ms,C_max_ms,R_moy_ms,R_max_ms,deadlines_manquees\n");
    if (fl) fprintf(fl, "N,vol,classe,risque,reaction_ms,budget_ms,dans_budget,porte,bus,versions\n");

    printf("\n=== Scenario de surcharge : au meme instant, N vols sont retardes de 20 min (1/3 faibles, 1/3 a surveiller,\n"
           "    1/3 critiques) et N/10 portes occupees tombent en panne. Le nombre d'evenements double d'un palier a l'autre. ===\n");
    printf("Reaction = evenement -> decision du vol, mesuree par A. Chaque rafale arrive 5 ms avant un reveil de T1 : l'attente\n"
           "de detection est la meme a chaque palier, seule la charge change. Budget = somme des deadlines de la chaine.\n\n");
    printf("     N | evene- | attente moy. file de C (ms)  | reaction moyenne (ms)        | reaction | jobs hors | decisions   | portes | bus     | coherence\n");
    printf("       | ments  |   crit /   surv / faible     |   crit /   surv / faible     | max (ms) | deadline  | hors budget | ok/dem | ok/dem  |\n");
    printf("-------+--------+------------------------------+------------------------------+----------+-----------+-------------+--------+---------+----------\n");
    for (int li = 0; li < g_nlevels && !atomic_load(&g_peer_lost); li++) {
        int N = g_levels[li];
        if (N > MAXF) N = MAXF;
        reset_level(N);
        int F = N / 10 > 0 ? N / 10 : 1;
        if (F > 16) F = 16;
        int64_t P = (int64_t)(TASK[TK_T1].T_ms * 1e6);              /* rafale 5 ms avant un reveil de T1 */
        int64_t rel = g_t0_mono + T1_PHASE_NS + ((now_ns() - g_t0_mono) / P + 2) * P;
        sleep_until(rel - 5000000LL);
        int64_t t_burst = now_ns();
        for (int f = 0; f < N; f++) inject(EV_DELAY, f, 20);
        for (int g = 0; g < F; g++) inject(EV_GATE_DOWN, g, 0);
        wait_quiet(400, 600, 20000);
        int stats_ok = collect_stats();
        log_flush();

        double sum[3] = { 0 }, mx[3] = { 0 }, all_max = 0;
        int cnt[3] = { 0 }, nb_out = 0, ndone = 0, gok = 0, gdem = F, bok = 0, bdem = 0;
        int64_t t_last = t_burst;
        char gb[16];
        pthread_mutex_lock(&RA.mx);
        for (int f = 0; f < N; f++) {
            if (!RA.last[f].have) continue;
            ndone++;
            double react = (RA.last[f].t - t_burst) / 1e6, chain = (RA.last[f].t - RA.last[f].t_event) / 1e6;
            int c = RA.last[f].cls < 3 ? RA.last[f].cls : 0, in = chain <= RA.last[f].budget;
            sum[c] += react; cnt[c]++; if (react > mx[c]) mx[c] = react;
            if (react > all_max) all_max = react;
            if (!in) nb_out++;
            if (RA.last[f].t > t_last) t_last = RA.last[f].t;
            if (f < F && RA.last[f].gate >= 0) gok++;
            if (c == 2) { bdem++; if (RA.last[f].bus >= 0) bok++; }
            if (fl) fprintf(fl, "%d,%s,%d,%.4f,%.3f,%d,%d,%s,%d,%d\n", N, FL[f].name, c, RA.last[f].risk, react, RA.last[f].budget, in,
                            gate_name(RA.last[f].gate, gb), RA.last[f].bus >= 0 ? RA.last[f].bus + 1 : 0, RA.last[f].version);
        }
        pthread_mutex_unlock(&RA.mx);
        long jobs_miss = 0;
        for (int i = 0; i < NAPP; i++) {
            int t = APP_TASKS[i];
            rstat_t s = S.st[t];
            jobs_miss += s.miss;
            if (tk && s.have) fprintf(tk, "%d,%s,%c,%d,%.0f,%ld,%.4f,%.4f,%.4f,%.4f,%ld\n", N, TASK[t].name, NODE_CH[TASK[t].node], PRIO[t],
                                     TASK[t].D_ms, s.n, s.meanC, s.maxC, s.meanR, s.maxR, s.miss);
        }
        int nfree, semv, coh = gm_check(&nfree, &semv) && ndone == N && stats_ok;
        double m3[3];
        for (int c = 0; c < 3; c++) m3[c] = cnt[c] ? sum[c] / cnt[c] : 0;
        printf("%6d | %6d | %6.1f / %6.1f / %6.1f     | %6.1f / %6.1f / %6.1f     | %8.1f | %9ld | %4d / %-4d | %2d/%-3d | %3d/%-3d | %s\n",
               N, N + F, S.wmean[2], S.wmean[1], S.wmean[0], m3[2], m3[1], m3[0], all_max, jobs_miss, nb_out, ndone, gok, gdem,
               bok, bdem, coh ? "OK" : "ECHEC");
        if (jobs_miss) {
            printf("       |   taches hors deadline :");
            for (int i = 0; i < NAPP; i++) {
                int t = APP_TASKS[i];
                if (S.st[t].miss) printf(" %s %ld/%ld (R max %.0f ms)", TASK[t].name, S.st[t].miss, S.st[t].n, S.st[t].maxR);
            }
            printf("\n");
        }
        fflush(stdout);
        uilog_always(TK_GEN, 0, "\"k\":\"level\",\"N\":%d,\"events\":%d,\"wait\":[%.3f,%.3f,%.3f],\"react\":[%.3f,%.3f,%.3f],"
                     "\"max_ms\":%.3f,\"jobs_miss\":%ld,\"budget_miss\":%d,\"decided\":%d,\"gates\":[%d,%d],\"bus\":[%d,%d],\"ok\":%d",
                     N, N + F, S.wmean[2], S.wmean[1], S.wmean[0], m3[2], m3[1], m3[0], all_max, jobs_miss, nb_out, ndone, gok, gdem,
                     bok, bdem, coh);
        if (lv) fprintf(lv, "%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%ld,%d,%d,%.3f,%.3f,%.3f,%d,%d,%d,%d,%.3f,%.3f,%.3f\n", N, N + F,
                        (t_last - t_burst) / 1e6, m3[2], m3[1], m3[0], all_max, jobs_miss, nb_out, ndone, mx[2], mx[1], mx[0], gok,
                        bok, bdem, coh, S.wmean[2], S.wmean[1], S.wmean[0]);
    }
    if (lv) fclose(lv);
    if (tk) fclose(tk);
    if (fl) fclose(fl);
    uilog_always(TK_GEN, 0, "\"k\":\"end\",\"stats_ok\":1");
    printf("\nLecture : tant que la charge reste sous la capacite des noeuds, toutes les taches respectent leur deadline. Quand le\n"
           "nombre d'evenements double au-dela, l'attente dans la file de C (T4) depasse 100 ms : l'IA sert d'abord les vols critiques\n"
           "(reaction la plus courte), les vols faibles et a surveiller absorbent le retard. L'IA protege, elle ne cree pas de capacite.\n");
}

/* ================================================================== NOEUD A */
static void pi_init_all(void)
{
    pi_mutex_init(&gm.mx); pi_mutex_init(&bus.mx); pi_mutex_init(&fl_mx); pi_mutex_init(&FEED.mx);
    pi_mutex_init(&EV.mx); pi_mutex_init(&RA.mx); pi_mutex_init(&S.mx); pi_mutex_init(&SENS.mx);
    pi_mutex_init(&g_job_mx); pi_mutex_init(&g_trace_mx); pi_mutex_init(&g_start_mx);
}

static int node_A(void)
{
    int load = !strcmp(g_scenario, "surcharge");
    g_load_mode = load;
    sem_init(&gm.free_count, 0, 0);
    sem_init(&bus.sem, 0, 0);
    inbox_init(&q_gate, 0, 1024);
    pthread_mutex_lock(&fl_mx);
    if (load) airport_load(g_levels[0]); else airport_demo();
    pthread_mutex_unlock(&fl_mx);
    resources_reset();

    pthread_t w[2], tg, t1, tgen;
    pthread_create(&w[0], NULL, thread_T4x, (void *)(intptr_t)TK_T4A);
    pthread_create(&w[1], NULL, thread_T4x, (void *)(intptr_t)TK_T4B);

    pthread_mutex_lock(&S.mx);
    while (S.ready < NNODES - 1 && !atomic_load(&g_peer_lost)) pthread_cond_wait(&S.cv, &S.mx);
    pthread_mutex_unlock(&S.mx);
    int lost = atomic_load(&g_peer_lost);
    if (!lost) {
        printf("Maillage complet : 4 noeuds, 12 connexions TCP, barriere READY franchie.\n");
        print_task_table_header();
        if (!load) {
            char gb[16];
            printf("\nAeroport (milestone 4) : TU701 -> G12, TU702 -> G20, TU703 -> G22 ; portes libres G15, G18 (semaphore = 2) ; %d bus.\n", bus.n);
            printf("TU701 : arrivee prevue 10:20, 240 passagers dont 35 en correspondance pour 11:15 (55 min).\n");
            build_scenario();
            printf("Scenario \"%s\" (1 minute simulee = %d ms reelles)%s :\n", g_scenario, g_speed_ms,
                   g_nosync ? "  [GateManager SANS mutex ni semaphore]" : "");
            for (int i = 0; i < NSCN; i++) {
                char sb[24];
                const char *k = SCN[i].kind == EV_DELAY ? "retard" : SCN[i].kind == EV_GATE_DOWN ? "porte indisponible"
                              : SCN[i].kind == EV_GATE_UP ? "porte reparee" : SCN[i].kind == EV_QUEUE ? "file de securite" : "fin";
                printf("  %s  %s", sim_str(SIM_START_S + SCN[i].t_min * 60, sb), k);
                if (SCN[i].kind == EV_DELAY) printf(" %s +%d min", FL[SCN[i].arg].name, SCN[i].val);
                if (SCN[i].kind == EV_GATE_DOWN || SCN[i].kind == EV_GATE_UP) printf(" %s", gate_name(SCN[i].arg, gb));
                if (SCN[i].kind == EV_QUEUE) printf(" %d personnes", SCN[i].val);
                printf("\n");
            }
            if (!strcmp(g_scenario, "interactif")) printf("  (evenements saisis au clavier)\n");
            printf("\nEn direct (noeud A ; la chronologie complete des 4 noeuds est affichee dans le bilan) :\n");
            printf("heure    depuis l'evt    noeud/tache  action\n");
            printf("-------- --------------  -----------  -------------------------------------------------------------------\n");
        }
        fflush(stdout);

        /* debut du scenario : 10:05:00 dans 300 ms, pour tous les noeuds */
        g_t0_mono = now_ns() + 300000000LL;
        g_t0_rt = now_rt() + 300000000LL;
        for (int j = NB; j < NNODES; j++) {
            msg_t s = mk(M_START, NULL);
            s.t0_rt = g_t0_rt; s.value = g_speed_ms; s.mode = (uint8_t)load;
            send_to(j, s);
        }
        atomic_store(&g_started, 1);
        {   /* etat initial pour l'interface web */
            char js[380], gb[16];
            int n = snprintf(js, sizeof js, "\"k\":\"init\",\"scenario\":\"%s\",\"t0\":%lld,\"speed\":%d,\"nbus\":%d,\"sem\":%d,"
                             "\"nosync\":%d,\"gates\":[", g_scenario, (long long)g_t0_mono, g_speed_ms, bus.n, gm_semval(), g_nosync);
            int first = 1;
            for (int k = 0; k < NGATES && !load && n < (int)sizeof js - 40; k++) {
                if (!gm.exists[k]) continue;
                n += snprintf(js + n, sizeof js - (size_t)n, "%s{\"g\":\"%s\",\"owner\":\"%s\"}", first ? "" : ",", gate_name(k, gb),
                              gm.owner[k] >= 0 ? FL[gm.owner[k]].name : "");
                first = 0;
            }
            if (n < (int)sizeof js - 4) snprintf(js + n, sizeof js - (size_t)n, "]");
            uilog_always(TK_GEN, 0, "%s", js);
        }
        pthread_create(&tg, NULL, thread_gate, NULL);
        pthread_create(&t1, NULL, thread_T1, NULL);
        sleep_until(g_t0_mono);

        if (load) {
            scenario_surcharge();
        } else {
            pthread_create(&tgen, NULL, thread_gen, NULL);
            pthread_join(tgen, NULL);
            wait_quiet(500, 300, 15000);
            msg_t q = mk(M_STATE_REQ, NULL);
            send_to(NC, q);
            struct timespec dl = deadline_rt(2000);
            pthread_mutex_lock(&RA.mx);
            while (!RA.state_done && !atomic_load(&g_peer_lost))
                if (pthread_cond_timedwait(&RA.cv, &RA.mx, &dl) == ETIMEDOUT) break;
            pthread_mutex_unlock(&RA.mx);
            int stats_ok = collect_stats();
            log_flush();
            sleep_ms(150);                   /* laisse les autres noeuds finir d'afficher leurs lignes */
            report_demo(stats_ok);
            write_demo_csv();
            uilog_always(TK_GEN, 0, "\"k\":\"end\",\"stats_ok\":%d", stats_ok);
        }
    }
    atomic_store(&g_stopping, 1);
    for (int j = NB; j < NNODES; j++) send_to(j, mk(M_SHUTDOWN, NULL));
    for (int i = 0; i < 2; i++) { msg_t s = mk(M_SHUTDOWN, NULL); s.t_recv = now_ns(); inbox_push(&g_in, &s); }
    { msg_t s = mk(M_SHUTDOWN, NULL); s.t_recv = now_ns(); inbox_push(&q_gate, &s); }
    for (int i = 0; i < 2; i++) pthread_join(w[i], NULL);
    if (!lost) { pthread_join(tg, NULL); pthread_join(t1, NULL); }
    log_stop();
    traces_write();
    lost = atomic_load(&g_peer_lost);
    printf("[A] arret : %zu messages recus, %zu jobs, erreurs de sequence = %d, SCHED_FIFO %s%s\n", g_ntrace, g_njobs,
           atomic_load(&g_seq_err), atomic_load(&g_rt_ok) ? "actif" : "inactif",
           lost ? " | EXECUTION INCOMPLETE : un noeud a ete perdu" : "");
    return lost ? 1 : 0;
}

/* ================================================================== chronologie consolidee (mode local) */
typedef struct { long long t; char line[480]; } cline_t;
static int cmp_cline(const void *a, const void *b)
{
    const cline_t *x = a, *y = b;
    return (x->t > y->t) - (x->t < y->t);
}
/* Fusionne les journaux des 4 noeuds (une seule machine : horloge monotone commune), tries par horodatage.
 * console : affiche aussi la chronologie ; le fichier <tag>_chronologie.txt est toujours ecrit. */
static void merge_chronology(int console)
{
    size_t n = 0, cap = 4096;
    cline_t *v = malloc(cap * sizeof *v);
    for (int k = 0; k < NNODES; k++) {
        char path[160];
        snprintf(path, sizeof path, "%s_chrono_%c.tsv", g_tag, NODE_CH[k]);
        FILE *f = fopen(path, "r");
        if (!f) continue;
        char buf[600];
        if (!fgets(buf, sizeof buf, f)) { fclose(f); continue; }
        while (fgets(buf, sizeof buf, f)) {
            long long tm, te; char node[4], task[16], txt[400];
            if (sscanf(buf, "%lld\t%lld\t%3[^\t]\t%15[^\t]\t%399[^\n]", &tm, &te, node, task, txt) != 5) continue;
            if (n == cap) { cap *= 2; v = realloc(v, cap * sizeof *v); }
            chrono_format(v[n].line, sizeof v[n].line, tm, te, node[0], task, txt);
            v[n].t = tm;
            n++;
        }
        fclose(f);
    }
    qsort(v, n, sizeof *v, cmp_cline);
    FILE *o = fopen_tag("chronologie.txt");
    if (o) fprintf(o, "Chronologie consolidee des 4 noeuds (scenario %s), triee par horodatage.\n"
                      "Colonnes : heure simulee de l'evenement d'origine, temps reel ecoule depuis cet evenement, noeud, tache, action.\n\n", g_scenario);
    if (console) {
        printf("\nChronologie consolidee des 4 noeuds (triee par horodatage ; heure simulee de l'evenement + temps reel ecoule) :\n");
        printf("heure    depuis l'evt    noeud/tache  action\n");
        printf("-------- --------------  -----------  -------------------------------------------------------------------\n");
    }
    for (size_t i = 0; i < n; i++) {
        if (o) fprintf(o, "%s\n", v[i].line);
        if (console) printf("%s\n", v[i].line);
    }
    if (o) fclose(o);
    free(v);
}

/* ================================================================== lancement */
static void usage(const char *p)
{
    fprintf(stderr,
            "usage :\n"
            "  %s <scenario> [options]                     4 noeuds en local (fork) sur 127.0.0.1\n"
            "  %s node A|B|C|D --hosts hA,hB,hC,hD [--scenario s] [options]   un noeud (multi-machines, Docker)\n"
            "scenarios : normal | retard | porte | enonce | simultane | interactif | surcharge\n"
            "options   : --retard min (defaut 20)  --porte Gnn (defaut G12)  --file n (defaut 120)\n"
            "            --speed ms (duree reelle d'une minute simulee, defaut 1000)  --levels 10,20,40,80,160,320\n"
            "            --nosync (demonstration : GateManager sans mutex ni semaphore)\n"
            "            --model f  --port p (defaut 7800)  --tag t (prefixe des fichiers, defaut : nom du scenario)\n",
            p, p);
    exit(1);
}

static int run_node(int self)
{
    g_self = self;
    if (self == NB && risk_model_load(&g_model, g_model_path) != 0) {
        fprintf(stderr, "[B] modele %s introuvable ou invalide\n", g_model_path);
        exit(1);
    }
    inbox_init(&g_in, self == NC || self == ND || self == NA, QCAP);   /* B : ordre d'arrivee */
    log_start();
    mesh_connect();
    if (self != NA) send_to(NA, mk(M_READY, NULL));
    switch (self) {
    case NA: return node_A();
    case NB: node_B(); break;
    case NC: node_C(); break;
    case ND: sensor_reset(); node_D(); break;
    }
    return 0;
}

static const char *SCENARIOS[] = { "normal", "retard", "porte", "enonce", "simultane", "interactif", "surcharge" };
static int is_scenario(const char *s)
{
    for (size_t i = 0; i < sizeof SCENARIOS / sizeof SCENARIOS[0]; i++) if (!strcmp(s, SCENARIOS[i])) return 1;
    return 0;
}

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (argc < 2) usage(argv[0]);
    compute_dm_priorities();
    pi_init_all();
    int node = -1, local = 1, i = 1;
    if (!strcmp(argv[1], "node")) {
        if (argc < 3 || strlen(argv[2]) != 1 || argv[2][0] < 'A' || argv[2][0] > 'D') usage(argv[0]);
        node = argv[2][0] - 'A'; local = 0; i = 3;
    } else if (is_scenario(argv[1])) { g_scenario = argv[1]; i = 2; }
    else usage(argv[0]);
    for (; i < argc; i++) {
        if (!strcmp(argv[i], "--model") && i + 1 < argc) g_model_path = argv[++i];
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) g_port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--scenario") && i + 1 < argc) { g_scenario = argv[++i]; if (!is_scenario(g_scenario)) usage(argv[0]); }
        else if (!strcmp(argv[i], "--retard") && i + 1 < argc) g_p_delay = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--porte") && i + 1 < argc) { const char *g = argv[++i]; g_p_gate = atoi(g + (toupper((unsigned char)g[0]) == 'G')); }
        else if (!strcmp(argv[i], "--file") && i + 1 < argc) g_p_queue = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--speed") && i + 1 < argc) { g_speed_ms = atoi(argv[++i]); if (g_speed_ms < 200) g_speed_ms = 200; }
        else if (!strcmp(argv[i], "--nosync")) g_nosync = 1;
        else if (!strcmp(argv[i], "--tag") && i + 1 < argc) snprintf(g_tag, sizeof g_tag, "%s", argv[++i]);
        else if (!strcmp(argv[i], "--levels") && i + 1 < argc) {
            char *s = strdup(argv[++i]), *tok, *save;
            g_nlevels = 0;
            for (tok = strtok_r(s, ",", &save); tok && g_nlevels < 16; tok = strtok_r(NULL, ",", &save)) {
                int v = atoi(tok);
                if (v > 0) g_levels[g_nlevels++] = v > MAXF ? MAXF : v;
            }
            free(s);
            if (!g_nlevels) usage(argv[0]);
        } else if (!strcmp(argv[i], "--hosts") && i + 1 < argc) {
            char *s = strdup(argv[++i]), *tok, *save;
            int k = 0;
            for (tok = strtok_r(s, ",", &save); tok && k < NNODES; tok = strtok_r(NULL, ",", &save), k++)
                snprintf(g_hosts[k], sizeof g_hosts[k], "%s", tok);
            free(s);
            if (k != NNODES) usage(argv[0]);
        } else usage(argv[0]);
    }
    if (g_p_gate < 10 || g_p_gate >= 10 + NGATES) g_p_gate = 12;
    if (!strcmp(g_scenario, "surcharge") && g_p_queue == 120) g_p_queue = 150;
    if (!g_tag[0]) snprintf(g_tag, sizeof g_tag, "%s", g_scenario);
    if (!local) return run_node(node);

    {
        risk_model_t probe;
        if (risk_model_load(&probe, g_model_path) != 0) {
            fprintf(stderr, "modele %s introuvable ou invalide (option --model)\n", g_model_path);
            return 1;
        }
    }
    printf("==================================================================================================\n");
    printf(" AI SMART AIRPORT - Milestone 8 : systeme complet (IA + threads + synchronisation + ordonnancement + reseau)\n");
    printf("==================================================================================================\n");
    printf("4 processus relies par TCP (127.0.0.1, ports %d-%d) | message : %zu octets | coeurs : %ld | scenario : %s\n",
           g_port, g_port + 3, sizeof(msg_t), sysconf(_SC_NPROCESSORS_ONLN), g_scenario);
    printf("  A vols et ressources (GEN, T1, T_gate, T4a, T4b)   B IA (T3)   C decision (T4, file IA)   D passagers (T2, T_pax)\n");
    fflush(stdout);
    g_local = 1;
    pid_t pid[NNODES] = { 0 };
    for (int n = NB; n < NNODES; n++) {
        pid[n] = fork();
        if (pid[n] < 0) { perror("fork"); return 1; }
        if (pid[n] == 0) {
            prctl(PR_SET_PDEATHSIG, SIGTERM);
            exit(run_node(n));
        }
    }
    int a_fail = run_node(NA);
    int bad = 0;
    for (int n = NB; n < NNODES; n++) {
        int st;
        waitpid(pid[n], &st, 0);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) bad++;
    }
    merge_chronology(0);                             /* version complete, une fois tous les noeuds arretes */
    printf("\nOrdonnancement SCHED_FIFO : %s | processus fils termines correctement : %d/3\n",
           atomic_load(&g_rt_ok) ? "actif" : "inactif (lancer avec sudo pour l'activer)", 3 - bad);
    printf("Fichiers : %s_chronologie.txt, %s_events.csv, %s_decisions.csv, %s_tasks.csv, %s_jobs_[ABCD].csv, %s_msgs_[ABCD].csv\n",
           g_tag, g_tag, g_tag, g_tag, g_tag, g_tag);
    return (bad || a_fail) ? 1 : 0;
}
