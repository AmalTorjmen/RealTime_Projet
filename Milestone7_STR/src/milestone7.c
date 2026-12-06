/*
 * milestone7.c - Milestone 7 : distribution et communication entre noeuds (AI SMART AIRPORT)
 *
 * PROGRAMME INDEPENDANT (seuls risk_model.c/.h et model_lr.txt, le modele du milestone 2, sont copies).
 *
 * ARCHITECTURE : 4 PROCESSUS (noeuds) qui ne partagent AUCUNE memoire et communiquent uniquement par
 * messages TCP. Ils peuvent tourner sur une seule machine (mode local, fork) ou sur 4 machines (--hosts).
 *
 *   A  VOLS      possede l'etat des vols et des portes (GateManager : mutex + semaphore compteur, M4).
 *                Genere les evenements (pilote du scenario), recoit les demandes de porte.
 *   B  IA        execute le modele (regression logistique) : evenement de vol -> risque de correspondance.
 *   C  ORDO      noeud decisionnel : classe de priorite (M6), file servie par risque + vieillissement,
 *                envoie les demandes de porte (-> A) et de traitement passagers (-> D), puis la decision.
 *   D  PASSAGERS traite le groupe de passagers en correspondance (temps de transfert, accompagnement).
 *
 *   Chaine d'un vol critique (7 messages) :
 *     A --FLIGHT_EVENT--> B --RISK--> C --GATE_REQ--> A --GATE_ASSIGNED--> C
 *                                       \--PAX_REQ--> D --PAX_DONE------> C --DECISION--> A
 *
 * MESSAGE : taille fixe (struct msg_t), contient au minimum un identifiant unique, un type, l'origine,
 * la destination, un numero de sequence par lien, l'horodatage de l'evenement initial et l'horodatage
 * d'emission (exigence de l'enonce : identifiant + type + horodatage).
 *
 * MESURES
 *   - latence de communication d'un saut  = t_recv - t_send   (horloge CLOCK_MONOTONIC, valable sur 1 machine)
 *   - attente dans la file du noeud       = t_pop  - t_recv
 *   - temps de bout en bout               = DECISION recue par A - evenement emis par A (horloge de A seule)
 *   - aller-retour (RTT) PING/PONG        (horloge de A seule, valable aussi entre machines)
 *
 * COHERENCE
 *   - TCP : ordre d'emission conserve sur chaque lien ; chaque recepteur verifie les numeros de sequence.
 *
 * ORDONNANCEMENT
 *   - Placement partitionne (cours, chapitre 9) : chaque tache est attachee a un noeud et ne migre jamais.
 *   - Dans un noeud : priorites fixes POSIX (SCHED_FIFO = politique temps reel de Linux, comme RM/DM au M5) ;
 *     les messages en attente dans C et D sont servis selon le risque IA + vieillissement 80 ms (M6).
 *   - Deadline verifiee : evenement -> decision <= 100 ms (deadline de T4, milestones 3 et 6).
 *   - A est le SEUL proprietaire de l'etat des portes (une seule source de verite) ; C n'en garde qu'une vue.
 *   - Fin de demo : A demande a C sa vue (STATE_REQ) et la compare a son GateManager.
 *   - Fin de chaque rafale : toutes les decisions recues, semaphore == nombre de portes libres,
 *     aucune double attribution.
 *
 * Utilisation : voir README.md  (make demo | make load | make run | make figs)
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <semaphore.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "risk_model.h"

/* ------------------------------------------------------------------ parametres */
enum { NA = 0, NB, NC, ND, NNODES };
static const char  NODE_CH[NNODES]   = { 'A', 'B', 'C', 'D' };
static const char *NODE_NAME[NNODES] = { "A-vols", "B-IA", "C-ordo", "D-passagers" };

#define MAGIC        0x50524941u   /* "AIRP" */
#define MAXF         1024          /* vols max par rafale                         */
#define QCAP         16384         /* capacite de la file d'entree d'un noeud     */
#define NGATES       20            /* portes G10 ... G29                          */
#define SEUIL_CRIT   0.70          /* memes seuils qu'au milestone 6              */
#define SEUIL_SURV   0.50
#define AGING_NS     (80L * 1000000L)
#define DEADLINE_MS  100.0         /* deadline de T4 (decision), milestones 3 et 6 : evenement -> decision */
#define GATE_SEARCH_US 200         /* recherche de porte DANS la section critique */
#define C_WORK_US    100           /* decision de C                               */
#define D_WORK_US    300           /* traitement du groupe de passagers           */
#define DEMO_GATE_WAIT_MS 20       /* attente bornee sur le semaphore des portes  */
#define A_WORKERS    2             /* 2 threads de A : demandes de porte concurrentes */

/* ------------------------------------------------------------------ temps */
static int64_t now_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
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
static atomic_int g_rt_ok;
static void try_rt(int prio)
{
    struct sched_param sp = { .sched_priority = prio };
    if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &sp) == 0) atomic_store(&g_rt_ok, 1);
}

/* ------------------------------------------------------------------ message */
enum {
    M_HELLO = 1, M_FLIGHT_EVENT, M_GATE_DOWN, M_RISK, M_GATE_REQ, M_GATE_ASSIGNED, M_PAX_REQ, M_PAX_DONE,
    M_DECISION, M_PING, M_PONG, M_STATE_REQ, M_STATE_REP, M_SHUTDOWN, M_READY, M_NTYPES
};
static const char *TYPE_NAME[M_NTYPES] = {
    "?", "HELLO", "FLIGHT_EVENT", "GATE_DOWN", "RISK", "GATE_REQ", "GATE_ASSIGNED", "PAX_REQ", "PAX_DONE",
    "DECISION", "PING", "PONG", "STATE_REQ", "STATE_REP", "SHUTDOWN", "READY"
};

#define F_VERBOSE 0x01   /* message de la demo : chaque noeud l'affiche */
#define F_LOAD    0x02   /* message de l'etude de charge : la porte est rendue apres la decision */

typedef struct __attribute__((packed)) {     /* champs ranges pour rester alignes (168 octets) */
    uint32_t magic;
    uint32_t id;          /* identifiant unique : (noeud << 24) | compteur          */
    uint32_t seq;         /* numero de sequence sur le lien src -> dst               */
    uint32_t corr;        /* id du message qui a provoque celui-ci (correlation)     */
    int64_t  t_event;     /* horodatage de l'evenement initial (emis par A)          */
    int64_t  t_send;      /* horodatage d'emission de CE message                     */
    double   risk, value;
    double   x[RISK_N_FEATURES];
    int32_t  run, n_burst, flight;
    uint16_t type;
    uint8_t  src, dst;
    uint8_t  flags, prio;
    int16_t  gate;        /* indice de porte, -1 si aucune                           */
    char     name[8];     /* identifiant du vol (TU701 ...)                          */
    int32_t  pad;
    /* champs locaux (remplis par le recepteur, pas significatifs sur le reseau) */
    int64_t  t_recv, t_pop;
} msg_t;
_Static_assert(sizeof(msg_t) == 168, "taille du message");

/* ------------------------------------------------------------------ configuration du noeud */
static int   g_self;
static char  g_hosts[NNODES][64] = { "127.0.0.1", "127.0.0.1", "127.0.0.1", "127.0.0.1" };
static int   g_port = 7700;
static const char *g_model_path = "model_lr.txt";
static char g_tag[48];                 /* prefixe des fichiers produits : demo, load ... */
static FILE *fopen_tag(const char *name)
{
    char path[128];
    snprintf(path, sizeof path, "%s_%s", g_tag, name);
    return fopen(path, "w");
}

static int             out_fd[NNODES] = { -1, -1, -1, -1 };
static pthread_mutex_t out_mx[NNODES];
static uint32_t        out_seq[NNODES];
static atomic_uint     g_msg_counter;
static atomic_int      g_seq_err, g_stopping;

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
        ssize_t r = send(fd, c, n, MSG_NOSIGNAL);     /* pas de SIGPIPE si le pair est parti */
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return -1;
        c += r; n -= (size_t)r;
    }
    return 0;
}

/* Prepare un message (copie des champs du message d'origine 'from' si fourni). */
static msg_t mk(int type, const msg_t *from)
{
    msg_t m;
    if (from) m = *from; else memset(&m, 0, sizeof m);
    m.type = (uint16_t)type;
    m.corr = from ? from->id : 0;
    if (!from) m.gate = -1;
    return m;
}
/* Envoi : un mutex par destination (plusieurs threads d'un noeud peuvent envoyer au meme noeud). */
static uint32_t send_to(int dst, msg_t m)
{
    m.magic = MAGIC;
    m.src = (uint8_t)g_self;
    m.dst = (uint8_t)dst;
    m.id = ((uint32_t)g_self << 24) | (atomic_fetch_add(&g_msg_counter, 1) & 0xFFFFFF);
    pthread_mutex_lock(&out_mx[dst]);
    m.seq = ++out_seq[dst];
    m.t_send = now_ns();                         /* horodatage au plus pres de l'emission */
    int rc = write_full(out_fd[dst], &m, sizeof m);
    pthread_mutex_unlock(&out_mx[dst]);
    if (rc != 0 && !atomic_load(&g_stopping))
        fprintf(stderr, "[%c] erreur d'envoi vers %c\n", NODE_CH[g_self], NODE_CH[dst]);
    return m.id;
}

/* ------------------------------------------------------------------ journal */
static void vlog(const msg_t *m, const char *fmt, ...)
{
    if (!(m->flags & F_VERBOSE)) return;
    char buf[256];
    va_list ap; va_start(ap, fmt); vsnprintf(buf, sizeof buf, fmt, ap); va_end(ap);
    printf("[%c | evt+%7.3f ms] %s\n", NODE_CH[g_self], (now_ns() - m->t_event) / 1e6, buf);
}

/* ------------------------------------------------------------------ trace des messages recus */
typedef struct { int run, n_burst, flight, prio; uint32_t id, seq, corr; int type, src, dst; int64_t t_event, t_send, t_recv, t_pop; } trace_t;
static trace_t        *g_trace;
static size_t          g_ntrace, g_captrace;
static pthread_mutex_t g_trace_mx = PTHREAD_MUTEX_INITIALIZER;

static void trace_add(const msg_t *m)
{
    pthread_mutex_lock(&g_trace_mx);
    if (g_ntrace == g_captrace) {
        g_captrace = g_captrace ? 2 * g_captrace : 4096;
        g_trace = realloc(g_trace, g_captrace * sizeof *g_trace);
    }
    g_trace[g_ntrace++] = (trace_t){ m->run, m->n_burst, m->flight, m->prio, m->id, m->seq, m->corr, m->type,
                                     m->src, m->dst, m->t_event, m->t_send, m->t_recv, m->t_pop };
    pthread_mutex_unlock(&g_trace_mx);
}
static void trace_write(void)
{
    char name[32];
    snprintf(name, sizeof name, "msgs_%c.csv", NODE_CH[g_self]);
    FILE *f = fopen_tag(name);
    if (!f) return;
    fprintf(f, "run,n_burst,flight,prio,id,seq,corr,type,src,dst,t_event_ns,t_send_ns,t_recv_ns,t_pop_ns,comm_us,file_us\n");
    for (size_t i = 0; i < g_ntrace; i++) {
        const trace_t *t = &g_trace[i];
        fprintf(f, "%d,%d,%d,%d,%u,%u,%u,%s,%c,%c,%lld,%lld,%lld,%lld,%.3f,%.3f\n", t->run, t->n_burst, t->flight,
                t->prio, t->id, t->seq, t->corr, TYPE_NAME[t->type], NODE_CH[t->src], NODE_CH[t->dst],
                (long long)t->t_event, (long long)t->t_send, (long long)t->t_recv, (long long)t->t_pop,
                (t->t_recv - t->t_send) / 1e3, (t->t_pop - t->t_recv) / 1e3);
    }
    fclose(f);
}

/* ------------------------------------------------------------------ file d'entree du noeud */
/* Tampon circulaire. A et B servent leurs messages dans l'ordre d'arrivee (retrait en tete, O(1)) ;
 * C et D servent le message de plus haut rang et ne decalent que les messages situes avant lui. */
typedef struct {
    msg_t *buf;
    int head, count, by_prio;
    pthread_mutex_t m;
    pthread_cond_t c;
} inbox_t;
static inbox_t g_in;
#define QAT(i) g_in.buf[(g_in.head + (i)) % QCAP]

static void inbox_init(int by_prio)
{
    g_in.buf = calloc(QCAP, sizeof(msg_t));
    g_in.by_prio = by_prio;
    pthread_mutex_init(&g_in.m, NULL);
    pthread_cond_init(&g_in.c, NULL);
}
static void inbox_push(const msg_t *e)
{
    pthread_mutex_lock(&g_in.m);
    if (g_in.count < QCAP) { QAT(g_in.count) = *e; g_in.count++; pthread_cond_signal(&g_in.c); }
    else fprintf(stderr, "[%c] file pleine : message perdu\n", NODE_CH[g_self]);
    pthread_mutex_unlock(&g_in.m);
}
static int prio_of(double r) { return r >= SEUIL_CRIT ? 2 : r >= SEUIL_SURV ? 1 : 0; }

/* Meme regle qu'au milestone 6 : rang = classe de risque, ou 3 si la demande a vieilli (> 80 ms).
 * Pour un RISK (file de C), la classe est calculee ici a partir du risque : c'est C qui la fixe, pas B.
 * SHUTDOWN a le rang le plus bas (traite en dernier). */
static int rank(const msg_t *e, int64_t t)
{
    if (e->type == M_SHUTDOWN) return -1;
    if (t - e->t_recv >= AGING_NS) return 3;
    return e->type == M_RISK ? prio_of(e->risk) : e->prio;
}
static void inbox_pop(msg_t *e)
{
    pthread_mutex_lock(&g_in.m);
    while (g_in.count == 0) pthread_cond_wait(&g_in.c, &g_in.m);
    int best = 0;
    if (g_in.by_prio) {
        int64_t t = now_ns();
        int rbest = rank(&QAT(0), t);
        for (int k = 1; k < g_in.count; k++) {        /* > strict : a rang egal, le plus ancien */
            int rk = rank(&QAT(k), t);
            if (rk > rbest) { best = k; rbest = rk; }
        }
    }
    *e = QAT(best);
    for (int k = best; k > 0; k--) QAT(k) = QAT(k - 1);  /* bouche le trou (rien a faire si best = 0) */
    g_in.head = (g_in.head + 1) % QCAP;
    g_in.count--;
    pthread_mutex_unlock(&g_in.m);
    e->t_pop = now_ns();
}

/* ------------------------------------------------------------------ PING / PONG (A) */
static pthread_mutex_t g_pong_mx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_pong_cv = PTHREAD_COND_INITIALIZER;
static uint32_t        g_pong_corr;
static int64_t         g_pong_t;

/* Echeance absolue pour pthread_cond_timedwait / sem_timedwait (horloge CLOCK_REALTIME par defaut). */
static struct timespec deadline_rt(long ms)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
    return ts;
}

/* Lien rompu (noeud arrete ou plante) : sans cela, A attendait indefiniment une reponse qui ne viendrait jamais. */
static atomic_int g_peer_lost;
static void on_link_lost(int src);   /* defini avec l'etat de A (reveille les attentes) */

/* ------------------------------------------------------------------ reception (1 thread par lien entrant) */
typedef struct { int fd, src; } rx_arg_t;
static void *thread_rx(void *a)
{
    rx_arg_t arg = *(rx_arg_t *)a; free(a);
    try_rt(85);
    uint32_t expect = 1;
    msg_t m;
    while (read_full(arg.fd, &m, sizeof m) == 0) {
        m.t_recv = now_ns();
        if (m.magic != MAGIC) { fprintf(stderr, "[%c] message corrompu\n", NODE_CH[g_self]); break; }
        if (m.seq != expect) atomic_fetch_add(&g_seq_err, 1);  /* trou ou desordre sur le lien */
        expect = m.seq + 1;
        if (m.type == M_PING) {                                /* reponse immediate : mesure du RTT */
            msg_t r = mk(M_PONG, &m);
            send_to(m.src, r);
            continue;
        }
        if (m.type == M_PONG) {
            pthread_mutex_lock(&g_pong_mx);
            g_pong_corr = m.corr; g_pong_t = m.t_recv;
            pthread_cond_signal(&g_pong_cv);
            pthread_mutex_unlock(&g_pong_mx);
            continue;
        }
        if (m.type == M_SHUTDOWN) atomic_store(&g_stopping, 1);   /* fermetures de liens attendues a partir d'ici */
        inbox_push(&m);
    }
    close(arg.fd);
    if (!atomic_load(&g_stopping)) on_link_lost(arg.src);
    return NULL;
}

/* ------------------------------------------------------------------ maillage TCP (chaque noeud <-> chaque noeud) */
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
    for (int i = 0; i < NNODES; i++) pthread_mutex_init(&out_mx[i], NULL);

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
        for (int tries = 0; tries < 600 && fd < 0; tries++) {    /* jusqu'a 30 s : les autres noeuds demarrent */
            struct addrinfo hints = { .ai_family = AF_INET, .ai_socktype = SOCK_STREAM }, *res;
            if (getaddrinfo(g_hosts[j], port, &hints, &res) == 0) {
                fd = socket(AF_INET, SOCK_STREAM, 0);
                if (connect(fd, res->ai_addr, res->ai_addrlen) != 0) { close(fd); fd = -1; }
                freeaddrinfo(res);
            }
            if (fd < 0) sleep_ms(50);
        }
        if (fd < 0) { fprintf(stderr, "[%c] impossible de joindre %c (%s:%s)\n", NODE_CH[g_self], NODE_CH[j], g_hosts[j], port); exit(1); }
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);   /* pas d'algorithme de Nagle */
        out_fd[j] = fd;
        msg_t h = mk(M_HELLO, NULL);
        h.magic = MAGIC; h.src = (uint8_t)g_self; h.dst = (uint8_t)j; h.seq = 0;
        write_full(fd, &h, sizeof h);
    }
    pthread_join(ta, NULL);
}

/* ------------------------------------------------------------------ utilitaires */
static const char *gate_name(int g, char *b)
{
    if (g < 0) return "aucune";
    snprintf(b, 16, "G%d", 10 + g);
    return b;
}
#define GATE(n) ((n) - 10)          /* GATE(12) = indice de G12 */

static int cmp_d(const void *a, const void *b)
{
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}
static double pct(double *v, int n, double p)   /* v trie */
{
    if (n <= 0) return 0;
    int i = (int)(p * (n - 1) + 0.5);
    return v[i];
}

/* Fin d'un noeud B/C/D : trace, bilan, sortie. */
static void node_exit(const char *extra)
{
    atomic_store(&g_stopping, 1);
    trace_write();
    printf("[%c] arret : %zu messages recus, erreurs de sequence = %d, SCHED_FIFO %s%s%s\n", NODE_CH[g_self], g_ntrace,
           atomic_load(&g_seq_err), atomic_load(&g_rt_ok) ? "actif" : "inactif", extra ? " | " : "", extra ? extra : "");
    fflush(stdout);
    _exit(0);
}

/* ================================================================== NOEUD B : IA */
static risk_model_t g_model;              /* charge AVANT la connexion au maillage (voir run_node) */
static void node_B(void)
{
    const risk_model_t model = g_model;
    try_rt(75);
    int n = 0; double sum = 0, mx = 0;
    for (;;) {
        msg_t m; inbox_pop(&m); trace_add(&m);
        if (m.type == M_SHUTDOWN) {
            char b[96]; snprintf(b, sizeof b, "%d inferences, moy %.2f us, max %.2f us", n, n ? sum / n : 0, mx);
            node_exit(b);
        }
        if (m.type != M_FLIGHT_EVENT) continue;
        int64_t t0 = now_ns();
        double x[RISK_N_FEATURES];
        memcpy(x, m.x, sizeof x);                              /* copie alignee des variables */
        double r = risk_model_predict(&model, x);              /* inference reelle */
        double us = (now_ns() - t0) / 1e3;
        n++; sum += us; if (us > mx) mx = us;
        msg_t o = mk(M_RISK, &m);
        o.risk = r; o.value = us;                              /* B fournit le risque ; la classe est fixee par C */
        vlog(&m, "recu FLIGHT_EVENT %s (comm %.0f us) -> IA : risque %.1f %% (inference %.2f us) -> RISK vers C",
             m.name, (m.t_recv - m.t_send) / 1e3, 100 * r, us);
        send_to(NC, o);
    }
}

/* ================================================================== NOEUD C : ordonnancement / decision */
typedef struct { int pending, gate, prio, done; double risk; } cflight_t;
static void node_C(void)
{
    static cflight_t fs[MAXF];
    int cur_run = -1, gate_down_view[NGATES] = { 0 };   /* vue (non autoritaire) des portes en panne */
    int ndec = 0, ndown = 0;
    try_rt(70);
    for (;;) {
        msg_t m; inbox_pop(&m); trace_add(&m);
        if (m.type == M_SHUTDOWN) {
            char b[96]; int nd = 0; for (int g = 0; g < NGATES; g++) nd += gate_down_view[g];
            snprintf(b, sizeof b, "%d decisions, %d alerte(s) de porte (%d porte(s) en panne dans sa vue)", ndec, ndown, nd);
            node_exit(b);
        }
        if (m.type != M_STATE_REQ) {
            if (m.run < cur_run) continue;                 /* reste d'une rafale terminee : ne doit pas effacer l'etat */
            if (m.run > cur_run) { memset(fs, 0, sizeof fs); cur_run = m.run; }
        }
        if (m.flight < 0 || m.flight >= MAXF) m.flight = 0;
        cflight_t *f = &fs[m.flight];
        char gb[16];
        switch (m.type) {
        case M_GATE_DOWN:
            if (m.gate >= 0 && m.gate < NGATES) gate_down_view[m.gate] = 1;
            ndown++;
            vlog(&m, "recu GATE_DOWN %s (comm %.0f us) : vue locale des portes mise a jour", gate_name(m.gate, gb),
                 (m.t_recv - m.t_send) / 1e3);
            break;
        case M_RISK:
            busy_us(C_WORK_US);
            m.prio = (uint8_t)prio_of(m.risk);             /* C fixe la classe (>= 70 % -> 2, >= 50 % -> 1) */
            f->risk = m.risk; f->prio = m.prio; f->gate = m.gate; f->done = 0;
            vlog(&m, "recu RISK %s = %.1f %% (comm %.0f us, attente file %.0f us) -> priorite %d%s", m.name, 100 * m.risk,
                 (m.t_recv - m.t_send) / 1e3, (m.t_pop - m.t_recv) / 1e3, m.prio,
                 m.prio == 2 ? " CRITIQUE : GATE_REQ -> A + PAX_REQ -> D" : m.prio == 1 ? " : PAX_REQ -> D" : " : simple notification");
            f->pending = 0;
            if (m.prio == 2) { send_to(NA, mk(M_GATE_REQ, &m)); f->pending++; }
            if (m.prio >= 1) { send_to(ND, mk(M_PAX_REQ, &m)); f->pending++; }
            break;
        case M_GATE_ASSIGNED:
            f->gate = m.gate; f->pending--;
            vlog(&m, "recu GATE_ASSIGNED %s -> %s (comm %.0f us)", m.name, gate_name(m.gate, gb), (m.t_recv - m.t_send) / 1e3);
            break;
        case M_PAX_DONE:
            f->pending--;
            vlog(&m, "recu PAX_DONE %s : transfert estime %.1f min (comm %.0f us)", m.name, m.value, (m.t_recv - m.t_send) / 1e3);
            break;
        case M_STATE_REQ:                                    /* vue de C, pour la verification de coherence */
            {
                int cnt = 0;
                for (int k = 0; k < MAXF; k++)
                    if (fs[k].done) { msg_t r = mk(M_STATE_REP, &m); r.flight = k; r.gate = (int16_t)fs[k].gate; r.prio = (uint8_t)fs[k].prio; send_to(NA, r); cnt++; }
                msg_t r = mk(M_STATE_REP, &m); r.flight = -1; r.n_burst = cnt;   /* marqueur de fin + nombre envoye */
                send_to(NA, r);
            }
            continue;
        default: continue;
        }
        if ((m.type == M_RISK || m.type == M_GATE_ASSIGNED || m.type == M_PAX_DONE) && f->pending == 0 && !f->done) {
            msg_t d = mk(M_DECISION, &m);
            d.gate = (int16_t)f->gate; d.prio = (uint8_t)f->prio; d.risk = f->risk;
            f->done = 1; ndec++;
            vlog(&m, "DECISION %s : porte %s, priorite %d -> A", m.name, gate_name(f->gate, gb), f->prio);
            send_to(NA, d);
        }
    }
}

/* ================================================================== NOEUD D : passagers */
static void node_D(void)
{
    int n = 0, pax = 0;
    try_rt(65);
    for (;;) {
        msg_t m; inbox_pop(&m); trace_add(&m);
        if (m.type == M_SHUTDOWN) { char b[96]; snprintf(b, sizeof b, "%d groupes traites, %d passagers", n, pax); node_exit(b); }
        if (m.type != M_PAX_REQ) continue;
        busy_us(D_WORK_US);
        /* temps de transfert : marche (80 m/min) + file de securite / debit */
        double t = m.x[RISK_GATE_DISTANCE] / 80.0 + m.x[RISK_SECURITY_QUEUE] / m.x[RISK_SECURITY_RATE];
        n++; pax += (int)m.x[RISK_N_CONNECTING];
        msg_t o = mk(M_PAX_DONE, &m);
        o.value = t;
        vlog(&m, "recu PAX_REQ %s (comm %.0f us) : groupe de %.0f passagers, transfert %.1f min, accompagnement %s -> PAX_DONE",
             m.name, (m.t_recv - m.t_send) / 1e3, m.x[RISK_N_CONNECTING], t, m.prio == 2 ? "PRIORITAIRE" : "standard");
        send_to(NC, o);
    }
}

/* ================================================================== NOEUD A : vols, portes, pilote du scenario */
/* --- GateManager (moniteur du milestone 4) : seul A modifie l'etat des portes --- */
static struct {
    int up[NGATES], owner[NGATES];       /* owner : vol (indice) ou -1 si libre ; 9999 = autre vol */
    sem_t free_count;                    /* nombre de portes libres et disponibles                */
    pthread_mutex_t mx;                  /* rend "chercher + marquer" indivisible                 */
    int double_alloc;
} gm;

/* Mutex et semaphore crees UNE seule fois (les reinitialiser pendant que les workers tournent est un
 * comportement indefini en POSIX) ; gm_reset() ne fait que remettre l'etat des portes a zero. */
static void gm_init_sync(void)
{
    pthread_mutexattr_t at;
    pthread_mutexattr_init(&at);
    pthread_mutexattr_setprotocol(&at, PTHREAD_PRIO_INHERIT);
    pthread_mutex_init(&gm.mx, &at);
    pthread_mutexattr_destroy(&at);
    sem_init(&gm.free_count, 0, 0);
}
static void gm_reset(int demo)
{
    pthread_mutex_lock(&gm.mx);
    gm.double_alloc = 0;
    int nfree = 0;
    for (int g = 0; g < NGATES; g++) {
        gm.up[g] = 1;
        gm.owner[g] = demo ? 9999 : -1;                 /* demo : aeroport charge, seules G15 et G18 sont libres */
        if (gm.owner[g] < 0) nfree++;
    }
    if (demo) {
        gm.owner[GATE(12)] = 2;   /* TU701 */
        gm.owner[GATE(20)] = 0;   /* TU702 */
        gm.owner[GATE(22)] = 1;   /* TU703 */
        gm.owner[GATE(15)] = -1;
        gm.owner[GATE(18)] = -1;
        nfree = 2;
    }
    while (sem_trywait(&gm.free_count) == 0) { }      /* semaphore remis a nfree */
    for (int k = 0; k < nfree; k++) sem_post(&gm.free_count);
    pthread_mutex_unlock(&gm.mx);
}
static int gm_reserve(int flight, int wait_ms)
{
    if (wait_ms <= 0) { if (sem_trywait(&gm.free_count) != 0) return -1; }
    else {
        struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += (long)wait_ms * 1000000L;
        ts.tv_sec += ts.tv_nsec / 1000000000L; ts.tv_nsec %= 1000000000L;
        while (sem_timedwait(&gm.free_count, &ts) != 0) if (errno != EINTR) return -1;
    }
    pthread_mutex_lock(&gm.mx);
    int got = -1;
    for (int g = 0; g < NGATES && got < 0; g++)
        if (gm.up[g] && gm.owner[g] == -1) got = g;
    busy_us(GATE_SEARCH_US);                         /* recherche dans la section critique */
    if (got >= 0) gm.owner[got] = flight;
    else { gm.double_alloc++; sem_post(&gm.free_count); }   /* incoherence : ne doit jamais arriver */
    pthread_mutex_unlock(&gm.mx);
    return got;
}
static void gm_release(int g, int flight)
{
    pthread_mutex_lock(&gm.mx);
    if (g >= 0 && gm.owner[g] == flight) {
        gm.owner[g] = -1;
        if (gm.up[g]) sem_post(&gm.free_count);
    }
    pthread_mutex_unlock(&gm.mx);
}
static int gm_set_unavailable(int g)                  /* retourne le vol qui perd sa porte (-1 sinon) */
{
    pthread_mutex_lock(&gm.mx);
    int lost = -1;
    if (gm.up[g]) {
        gm.up[g] = 0;
        if (gm.owner[g] == -1) sem_trywait(&gm.free_count);
        else { lost = gm.owner[g]; gm.owner[g] = -1; }
    }
    pthread_mutex_unlock(&gm.mx);
    return lost;
}
static int gm_check(int *nfree, int *semv)            /* coherence : semaphore == portes libres */
{
    pthread_mutex_lock(&gm.mx);
    int n = 0;
    for (int g = 0; g < NGATES; g++) if (gm.up[g] && gm.owner[g] == -1) n++;
    sem_getvalue(&gm.free_count, semv);
    pthread_mutex_unlock(&gm.mx);
    *nfree = n;
    return n == *semv && gm.double_alloc == 0;
}

/* --- vols : memes trois profils qu'au milestone 6 (seul time_remaining varie) --- */
typedef struct { const char *name; double x[RISK_N_FEATURES]; } prof_t;
static const prof_t PROF[3] = {
    { "TU702", { 20, 35, 67, 450, 60, 10, 1, 0, 6 } },   /* ~22 % */
    { "TU703", { 20, 35, 60, 450, 60, 10, 1, 0, 6 } },   /* ~63 % */
    { "TU701", { 20, 35, 55, 450, 60, 10, 1, 0, 6 } },   /* ~87 % */
};

/* --- etat d'une rafale, cote A --- */
static struct {
    pthread_mutex_t mx; pthread_cond_t cv;
    int run, n, finals, state_done, state_expected, state_mismatch, state_n, ready;
    int64_t t_sent[MAXF], t_final[MAXF];
    int prio[MAXF], gate[MAXF], done[MAXF];
    double risk[MAXF];
} R = { .mx = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };

static void on_link_lost(int src)
{
    if (src < 0 || src >= NNODES) src = 0;
    if (g_self == NA) {                       /* A : abandonne les attentes en cours, le bilan le signalera */
        fprintf(stderr, "[A] lien avec %c rompu : le noeud %s ne repond plus\n", NODE_CH[src], NODE_NAME[src]);
        atomic_store(&g_peer_lost, 1);
        pthread_mutex_lock(&R.mx); pthread_cond_broadcast(&R.cv); pthread_mutex_unlock(&R.mx);
        pthread_mutex_lock(&g_pong_mx); pthread_cond_broadcast(&g_pong_cv); pthread_mutex_unlock(&g_pong_mx);
    } else if (src == NA) {                   /* B, C, D : sans A (pilote) il n'y a plus rien a faire */
        fprintf(stderr, "[%c] lien avec A rompu : arret du noeud\n", NODE_CH[g_self]);
        msg_t s = mk(M_SHUTDOWN, NULL);
        s.t_recv = now_ns();
        inbox_push(&s);
    }
}

static void *thread_A_worker(void *a)
{
    (void)a; try_rt(72);
    char gb[16];
    for (;;) {
        msg_t m; inbox_pop(&m); trace_add(&m);
        if (m.type == M_SHUTDOWN) return NULL;
        switch (m.type) {
        case M_GATE_REQ: {                                 /* deux workers -> demandes concurrentes */
            int g = gm_reserve(m.flight, (m.flags & F_LOAD) ? 0 : DEMO_GATE_WAIT_MS);
            msg_t o = mk(M_GATE_ASSIGNED, &m);
            o.gate = (int16_t)g;
            vlog(&m, "recu GATE_REQ %s (comm %.0f us) -> GateManager : %s reservee", m.name, (m.t_recv - m.t_send) / 1e3, gate_name(g, gb));
            send_to(NC, o);
            break;
        }
        case M_DECISION: {
            int64_t t = m.t_recv;
            /* charge : le vol libere sa porte AVANT que la decision soit comptee. Dans l'ordre inverse, le pilote
             * pouvait verifier "20 portes libres" alors que la derniere porte n'etait pas encore rendue. */
            if (m.flags & F_LOAD) gm_release(m.gate, m.flight);
            pthread_mutex_lock(&R.mx);
            if (m.run == R.run && m.flight < R.n && !R.done[m.flight]) {
                R.done[m.flight] = 1; R.t_final[m.flight] = t;
                R.prio[m.flight] = m.prio; R.gate[m.flight] = m.gate; R.risk[m.flight] = m.risk;
                R.finals++;
                pthread_cond_broadcast(&R.cv);
            }
            pthread_mutex_unlock(&R.mx);
            vlog(&m, "recu DECISION %s : porte %s (comm %.0f us) -> evenement -> decision = %.3f ms", m.name,
                 gate_name(m.gate, gb), (m.t_recv - m.t_send) / 1e3, (t - m.t_event) / 1e6);
            break;
        }
        case M_READY:                                      /* barriere de demarrage */
            pthread_mutex_lock(&R.mx);
            R.ready++;
            pthread_cond_broadcast(&R.cv);
            pthread_mutex_unlock(&R.mx);
            break;
        case M_STATE_REP:
            pthread_mutex_lock(&R.mx);
            if (m.flight < 0) { R.state_done = 1; R.state_expected = m.n_burst; }   /* 2 workers : la fin peut arriver avant le dernier */
            else {
                R.state_n++;
                int ok;
                pthread_mutex_lock(&gm.mx);
                ok = (m.gate < 0) || gm.owner[m.gate] == m.flight;  /* la vue de C == la verite de A */
                pthread_mutex_unlock(&gm.mx);
                if (!ok) R.state_mismatch++;
            }
            pthread_cond_broadcast(&R.cv);
            pthread_mutex_unlock(&R.mx);
            break;
        default: break;
        }
    }
}

static void run_reset(int run, int n)
{
    pthread_mutex_lock(&R.mx);
    R.run = run; R.n = n; R.finals = 0; R.state_done = 0; R.state_mismatch = 0; R.state_n = 0;
    memset(R.done, 0, sizeof R.done);
    memset(R.prio, 0, sizeof R.prio);
    memset(R.risk, 0, sizeof R.risk);
    for (int k = 0; k < MAXF; k++) R.gate[k] = -1;   /* vol sans decision : "aucune" (et non G10) */
    pthread_mutex_unlock(&R.mx);
}
/* Attend les N decisions, reveillee par chaque DECISION (et non plus par sondage toutes les 1 ms). */
static int wait_finals(int n, int timeout_ms)
{
    struct timespec dl = deadline_rt(timeout_ms);
    pthread_mutex_lock(&R.mx);
    while (R.finals < n && !atomic_load(&g_peer_lost))
        if (pthread_cond_timedwait(&R.cv, &R.mx, &dl) == ETIMEDOUT) break;
    int f = R.finals;
    pthread_mutex_unlock(&R.mx);
    return f;
}
static msg_t flight_event(int run, int n, int k, const prof_t *p, int flags)
{
    msg_t e = mk(M_FLIGHT_EVENT, NULL);
    e.run = run; e.n_burst = n; e.flight = k; e.flags = (uint8_t)flags;
    memcpy(e.x, p->x, sizeof e.x);
    snprintf(e.name, sizeof e.name, "%s", p->name);
    if (n > 3) snprintf(e.name, sizeof e.name, "V%04d", k);
    e.t_event = now_ns();
    return e;
}

/* --- PING/PONG : temps de communication aller-retour, noeud par noeud --- */
static void scenario_rtt(int npings)
{
    printf("\n=== Temps de communication : %d PING/PONG sequentiels par noeud (message de %zu octets) ===\n", npings, sizeof(msg_t));
    printf("  noeud | RTT moyen | RTT p50 | RTT p99 | RTT max  (us) | aller simple estime = RTT/2\n");
    FILE *f = fopen_tag("rtt.csv");
    if (f) fprintf(f, "peer,i,rtt_us\n");
    double *v = malloc(sizeof(double) * (size_t)npings);
    for (int j = NB; j < NNODES; j++) {
        int ok = 1;
        for (int i = 0; i < npings && ok; i++) {
            msg_t p = mk(M_PING, NULL);
            pthread_mutex_lock(&g_pong_mx);
            g_pong_corr = 0;
            pthread_mutex_unlock(&g_pong_mx);
            int64_t t0 = now_ns();
            uint32_t myid = send_to(j, p);
            struct timespec dl = deadline_rt(1000);     /* un PONG doit revenir en bien moins d'1 s */
            pthread_mutex_lock(&g_pong_mx);
            while (g_pong_corr != myid && ok)
                if (atomic_load(&g_peer_lost) || pthread_cond_timedwait(&g_pong_cv, &g_pong_mx, &dl) == ETIMEDOUT) ok = 0;
            int64_t t1 = g_pong_t;
            pthread_mutex_unlock(&g_pong_mx);
            if (!ok) break;
            v[i] = (t1 - t0) / 1e3;
            if (f) fprintf(f, "%c,%d,%.3f\n", NODE_CH[j], i, v[i]);
        }
        if (!ok) { printf("  %-11s | pas de reponse au PING : mesure abandonnee\n", NODE_NAME[j]); continue; }
        double s = 0; for (int i = 0; i < npings; i++) s += v[i];
        qsort(v, (size_t)npings, sizeof *v, cmp_d);
        printf("  %-11s | %9.1f | %7.1f | %7.1f | %8.1f      | %.1f us\n", NODE_NAME[j], s / npings, pct(v, npings, .5),
               pct(v, npings, .99), v[npings - 1], s / npings / 2);
    }
    free(v);
    if (f) fclose(f);
}

/* --- scenario de l'enonce --- */
static void scenario_demo(void)
{
    printf("\n=== Scenario : TU701 retard 20 min, G12 indisponible, TU702 et TU703 arrivent en meme temps ===\n");
    printf("Etat initial (A) : TU701->G12, TU702->G20, TU703->G22 ; portes libres : G15, G18 (semaphore = 2)\n\n");
    run_reset(0, 3);
    /* 10h05 : G12 tombe en panne ; A met a jour SON etat (verite) puis informe C */
    msg_t d = mk(M_GATE_DOWN, NULL);
    d.flags = F_VERBOSE; d.gate = GATE(12); d.flight = -1; d.t_event = now_ns();
    int lost = gm_set_unavailable(GATE(12));
    vlog(&d, "G12 indisponible (GateManager) : %s perd sa porte -> GATE_DOWN vers C", lost >= 0 ? PROF[lost].name : "aucun vol");
    send_to(NC, d);
    /* trois situations simultanees, envoyees du moins au plus risque : C doit quand meme traiter TU701 d'abord */
    for (int k = 0; k < 3; k++) {
        msg_t e = flight_event(0, 3, k, &PROF[k], F_VERBOSE);
        e.gate = (int16_t)(k == 2 ? -1 : k == 0 ? GATE(20) : GATE(22));
        R.t_sent[k] = e.t_event;
        vlog(&e, "evenement %s (retard %.0f min, %.0f correspondances) -> FLIGHT_EVENT vers B", e.name, e.x[RISK_DELAY], e.x[RISK_N_CONNECTING]);
        send_to(NB, e);
    }
    int got = wait_finals(3, 5000);
    printf("\n  vol    risque  prio  porte finale  evenement -> decision (mesure par A)\n");
    char gb[16];
    for (int k = 2; k >= 0; k--) {
        if (!R.done[k]) { printf("  %s  pas de decision recue\n", PROF[k].name); continue; }
        printf("  %s  %5.1f %%   %d    %-6s        %8.3f ms\n", PROF[k].name, 100 * R.risk[k], R.prio[k], gate_name(R.gate[k], gb),
               (R.t_final[k] - R.t_sent[k]) / 1e6);
    }
    /* coherence : la vue de C doit correspondre a l'etat des portes de A */
    msg_t q = mk(M_STATE_REQ, NULL); q.run = 0;
    send_to(NC, q);
    struct timespec dl = deadline_rt(2000);
    int state_ok = 1;
    pthread_mutex_lock(&R.mx);
    while ((!R.state_done || R.state_n < R.state_expected) && state_ok)
        if (atomic_load(&g_peer_lost) || pthread_cond_timedwait(&R.cv, &R.mx, &dl) == ETIMEDOUT) state_ok = 0;
    int nf, sv, ok = gm_check(&nf, &sv);
    printf("\n  Coherence : %d/3 decisions | vue de C comparee a A : %d vols, %d divergence(s)%s | "
           "semaphore = %d, portes libres = %d | double attribution : %d  =>  %s\n",
           got, R.state_n, R.state_mismatch, state_ok ? "" : " (C n'a pas repondu)", sv, nf, gm.double_alloc,
           (ok && state_ok && R.state_mismatch == 0 && got == 3) ? "COHERENT" : "INCOHERENT");
    pthread_mutex_unlock(&R.mx);
}

/* --- etude de charge : rafales de N vols simultanes --- */
static void scenario_load(int rounds)
{
    static const int NS[] = { 1, 10, 50, 100, 200, 500, 1000 };
    printf("\n=== Etude de charge : rafales de N vols emis en meme temps par A, %d rafales par point ===\n", rounds);
    printf("Messages par vol : 3 (faible), 5 (a surveiller), 7 (critique). Temps en ms, mesures par A (evenement -> DECISION).\n");
    printf("Deadline evenement -> decision : %.0f ms (T4, milestones 3 et 6). C et D servent les messages par risque IA + vieillissement.\n", DEADLINE_MS);
    printf("Fichiers : %s_summary.csv, %s_e2e.csv, %s_msgs_[ABCD].csv\n\n", g_tag, g_tag, g_tag);
    printf("     N | messages | duree ms | debit msg/s | E2E moy |  max   | moyenne crit / surv / faible | deadlines manquees crit/surv/faible | portes ok/dem. | coherence\n");
    printf("-------+----------+----------+-------------+---------+--------+------------------------------+-------------------------------------+----------------+----------\n");
    FILE *csv = fopen_tag("e2e.csv");
    if (csv) fprintf(csv, "N,run,flight,prio,risk,e2e_ms,gate,deadline_ok\n");
    FILE *sum = fopen_tag("summary.csv");
    if (sum) fprintf(sum, "N,messages,duree_ms,debit_msg_s,e2e_moy_ms,e2e_p95_ms,e2e_max_ms,crit_moy_ms,crit_max_ms,surv_moy_ms,faible_moy_ms,"
                          "vols_crit,vols_surv,vols_faible,miss_crit,miss_surv,miss_faible,portes_ok,portes_dem,coherent\n");
    int run = 1;
    static double v[MAXF * 10], vc[MAXF * 10];
    for (size_t i = 0; i < sizeof NS / sizeof NS[0]; i++) {
        int N = NS[i], nv = 0, nc = 0, msgs = 0, gok = 0, gdem = 0, coh = 1;
        int ncls[3] = { 0 }, miss[3] = { 0 };     /* par classe : 0 faible, 1 a surveiller, 2 critique */
        double scls[3] = { 0 };
        double dur = 0;
        for (int r = 0; r < rounds; r++, run++) {
            run_reset(run, N);
            msg_t ev[MAXF];
            for (int k = 0; k < N; k++) ev[k] = flight_event(run, N, k, &PROF[k % 3], F_LOAD);
            int64_t t_first = now_ns();
            for (int k = 0; k < N; k++) { ev[k].t_event = now_ns(); R.t_sent[k] = ev[k].t_event; send_to(NB, ev[k]); }
            int got = wait_finals(N, 20000);
            int64_t t_last = t_first;
            pthread_mutex_lock(&R.mx);
            for (int k = 0; k < N; k++) {
                if (!R.done[k]) continue;
                double e2e = (R.t_final[k] - R.t_sent[k]) / 1e6;
                int p = R.prio[k] < 0 ? 0 : R.prio[k] > 2 ? 2 : R.prio[k];
                int ok_dl = e2e <= DEADLINE_MS;
                v[nv++] = e2e;
                ncls[p]++; scls[p] += e2e; if (!ok_dl) miss[p]++;
                if (p == 2) { vc[nc++] = e2e; gdem++; if (R.gate[k] >= 0) gok++; }
                msgs += 3 + (p >= 1 ? 2 : 0) + (p == 2 ? 2 : 0);
                if (R.t_final[k] > t_last) t_last = R.t_final[k];
                if (csv) fprintf(csv, "%d,%d,%d,%d,%.4f,%.4f,%d,%d\n", N, run, k, p, R.risk[k], e2e, R.gate[k], ok_dl);
            }
            pthread_mutex_unlock(&R.mx);
            dur += (t_last - t_first) / 1e6;
            /* les portes sont rendues avant que la decision soit comptee : verification immediate possible */
            int nf, sv;
            if (got != N || !gm_check(&nf, &sv) || nf != NGATES) coh = 0;
            if (atomic_load(&g_peer_lost)) break;
            sleep_ms(30);                          /* pause entre deux rafales */
        }
        if (nv == 0 || atomic_load(&g_peer_lost)) {
            printf("%6d | etude interrompue : %s\n", N, nv ? "un noeud ne repond plus" : "aucune decision recue");
            break;
        }
        qsort(v, (size_t)nv, sizeof *v, cmp_d); qsort(vc, (size_t)nc, sizeof *vc, cmp_d);
        double s = 0;
        for (int k = 0; k < nv; k++) s += v[k];
        double mc[3];
        for (int p = 0; p < 3; p++) mc[p] = ncls[p] ? scls[p] / ncls[p] : 0;
        double deb = dur > 0 ? msgs / (dur / 1e3) : 0;
        char dl[3][24];
        for (int p = 0; p < 3; p++) snprintf(dl[p], sizeof dl[p], "%d/%d", miss[p], ncls[p]);
        printf("%6d | %8d | %8.2f | %11.0f | %7.3f | %6.2f | %8.2f / %7.2f / %7.2f | %10s / %10s / %10s | %5d / %-6d | %s\n",
               N, msgs / rounds, dur / rounds, deb, s / nv, v[nv - 1], mc[2], mc[1], mc[0], dl[2], dl[1], dl[0], gok, gdem,
               coh ? "OK" : "ECHEC");
        if (sum) fprintf(sum, "%d,%d,%.3f,%.0f,%.4f,%.4f,%.4f,%.4f,%.4f,%.4f,%.4f,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", N, msgs / rounds,
                         dur / rounds, deb, s / nv, pct(v, nv, .95), v[nv - 1], mc[2], nc ? vc[nc - 1] : 0, mc[1], mc[0],
                         ncls[2], ncls[1], ncls[0], miss[2], miss[1], miss[0], gok, gdem, coh);
        fflush(stdout);
    }
    if (csv) fclose(csv);
    if (sum) fclose(sum);
    printf("(%d portes : en rafale, seuls les premiers vols critiques obtiennent une porte, les autres recoivent \"aucune\" sans attendre.)\n", NGATES);
}

static int node_A(const char *scenario, int rounds, int npings)
{
    int demo = !strcmp(scenario, "demo") || !strcmp(scenario, "all");
    gm_init_sync();
    gm_reset(demo);
    pthread_t w[A_WORKERS];
    for (int i = 0; i < A_WORKERS; i++) pthread_create(&w[i], NULL, thread_A_worker, NULL);
    try_rt(80);
    /* Barriere : on attend que B, C et D aient TOUS leurs liens etablis (sinon le premier message
     * attendrait qu'un noeud finisse de se connecter, ce qui fausserait la premiere mesure). */
    pthread_mutex_lock(&R.mx);
    while (R.ready < NNODES - 1 && !atomic_load(&g_peer_lost)) pthread_cond_wait(&R.cv, &R.mx);
    pthread_mutex_unlock(&R.mx);
    if (!atomic_load(&g_peer_lost)) {
        printf("Maillage complet : 4 noeuds, 12 connexions TCP, barriere READY franchie.\n");

        if (demo) {
            scenario_demo();
            scenario_rtt(npings);
        }
        if (!strcmp(scenario, "load") || !strcmp(scenario, "all")) {
            gm_reset(0);                              /* aeroport vide pour l'etude de charge */
            scenario_load(rounds);
        }
        sleep_ms(50);
    }
    atomic_store(&g_stopping, 1);
    for (int j = NB; j < NNODES; j++) send_to(j, mk(M_SHUTDOWN, NULL));
    for (int i = 0; i < A_WORKERS; i++) { msg_t s = mk(M_SHUTDOWN, NULL); s.t_recv = now_ns(); inbox_push(&s); }
    for (int i = 0; i < A_WORKERS; i++) pthread_join(w[i], NULL);
    trace_write();
    int lost = atomic_load(&g_peer_lost);
    printf("[A] arret : %zu messages recus, erreurs de sequence = %d, SCHED_FIFO %s%s\n", g_ntrace, atomic_load(&g_seq_err),
           atomic_load(&g_rt_ok) ? "actif" : "inactif", lost ? " | EXECUTION INCOMPLETE : un noeud a ete perdu" : "");
    return lost ? 1 : 0;
}

/* ================================================================== main */
static void usage(const char *p)
{
    fprintf(stderr,
            "usage :\n"
            "  %s demo|load|all [options]              4 noeuds en local (fork) sur 127.0.0.1\n"
            "  %s node A|B|C|D --hosts hA,hB,hC,hD [--scenario demo|load|all] [options]   un noeud (multi-machines)\n"
            "options : --model f  --port p (defaut 7700)  --rounds n (defaut 5)  --pings n (defaut 1000)\n"
            "          --tag t (prefixe des CSV, defaut <scenario>)\n",
            p, p);
    exit(1);
}

static int run_node(int self, const char *scenario, int rounds, int npings)
{
    g_self = self;
    /* B charge le modele AVANT de rejoindre le maillage : en cas d'echec il ne se connecte pas, et les autres
     * noeuds s'arretent avec un message clair au lieu d'attendre des reponses qui ne viendront jamais. */
    if (self == NB && risk_model_load(&g_model, g_model_path) != 0) {
        fprintf(stderr, "[B] modele %s introuvable ou invalide\n", g_model_path);
        exit(1);
    }
    /* C et D servent leur file par priorite IA (risque calcule par B, classe fixee par C) + vieillissement ;
     * A et B servent la leur dans l'ordre d'arrivee (pas de decision a prioriser chez eux). */
    inbox_init(self == NC || self == ND);
    mesh_connect();
    if (self != NA) {                                   /* "mes 3 liens sortants et 3 entrants sont prets" */
        send_to(NA, mk(M_READY, NULL));
    }
    switch (self) {
    case NA: return node_A(scenario, rounds, npings);
    case NB: node_B(); break;
    case NC: node_C(); break;
    case ND: node_D(); break;
    }
    return 0;
}

int main(int argc, char **argv)
{
    setvbuf(stdout, NULL, _IOLBF, 0);     /* une ligne a la fois : les journaux des 4 processus s'entrelacent proprement */
    if (argc < 2) usage(argv[0]);
    const char *scenario = "all";
    int node = -1, rounds = 5, npings = 1000, local = 1;
    int i = 1;
    if (!strcmp(argv[1], "node")) {
        if (argc < 3 || strlen(argv[2]) != 1 || argv[2][0] < 'A' || argv[2][0] > 'D') usage(argv[0]);
        node = argv[2][0] - 'A'; local = 0; i = 3;
    } else if (!strcmp(argv[1], "demo") || !strcmp(argv[1], "load") || !strcmp(argv[1], "all")) {
        scenario = argv[1]; i = 2;
    } else usage(argv[0]);
    for (; i < argc; i++) {
        if (!strcmp(argv[i], "--model") && i + 1 < argc) g_model_path = argv[++i];
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) g_port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--rounds") && i + 1 < argc) { rounds = atoi(argv[++i]); if (rounds < 1) rounds = 1; if (rounds > 10) rounds = 10; }
        else if (!strcmp(argv[i], "--pings") && i + 1 < argc) { npings = atoi(argv[++i]); if (npings < 10) npings = 10; }
        else if (!strcmp(argv[i], "--scenario") && i + 1 < argc) scenario = argv[++i];
        else if (!strcmp(argv[i], "--tag") && i + 1 < argc) snprintf(g_tag, sizeof g_tag, "%s", argv[++i]);
        else if (!strcmp(argv[i], "--hosts") && i + 1 < argc) {
            char *s = strdup(argv[++i]), *tok, *save;
            int k = 0;
            for (tok = strtok_r(s, ",", &save); tok && k < NNODES; tok = strtok_r(NULL, ",", &save), k++)
                snprintf(g_hosts[k], sizeof g_hosts[k], "%s", tok);
            free(s);
            if (k != NNODES) usage(argv[0]);
        } else usage(argv[0]);
    }

    if (!g_tag[0]) snprintf(g_tag, sizeof g_tag, "%s", scenario);
    if (!local) return run_node(node, scenario, rounds, npings);

    {   /* mode local : verifier le modele avant de creer les 4 processus (echec immediat et explicite) */
        risk_model_t probe;
        if (risk_model_load(&probe, g_model_path) != 0) {
            fprintf(stderr, "modele %s introuvable ou invalide (option --model)\n", g_model_path);
            return 1;
        }
    }
    printf("=== AI SMART AIRPORT - Milestone 7 : distribution et communication entre noeuds ===\n");
    printf("4 processus relies par TCP (127.0.0.1, ports %d-%d) | message : %zu octets | coeurs : %ld\n",
           g_port, g_port + 3, sizeof(msg_t), sysconf(_SC_NPROCESSORS_ONLN));
    fflush(stdout);
    pid_t pid[NNODES] = { 0 };
    for (int n = NB; n < NNODES; n++) {               /* B, C, D : processus fils */
        pid[n] = fork();
        if (pid[n] == 0) {
            prctl(PR_SET_PDEATHSIG, SIGTERM);          /* un fils ne survit pas au processus A */
            run_node(n, scenario, rounds, npings);
            _exit(0);
        }
    }
    int a_fail = run_node(NA, scenario, rounds, npings);   /* A : le processus parent pilote le scenario */
    int bad = 0;
    for (int n = NB; n < NNODES; n++) {
        int st; waitpid(pid[n], &st, 0);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) bad++;
    }
    printf("\nOrdonnancement SCHED_FIFO (noeud A) : %s | processus fils termines correctement : %d/3\n",
           atomic_load(&g_rt_ok) ? "actif" : "inactif (lancer avec sudo pour l'activer)", 3 - bad);
    return (bad != 0 || a_fail) ? 1 : 0;
}
