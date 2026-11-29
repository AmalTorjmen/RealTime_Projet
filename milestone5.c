/*
 * AI SMART AIRPORT - Milestone 5 : Ordonnancement temps reel RM, DM, EDF
 *
 * Simulateur d'ordonnancement preemptif monoprocesseur, ecrit en C POSIX.
 *   - une simulation par politique (RM, DM, EDF), chacune dans son propre
 *     thread POSIX (pthread_create / pthread_join) : etats independants ;
 *   - temps discret, 1 tick = 10 us ;
 *   - activations au pire cas : taches periodiques a leur periode, taches
 *     sporadiques au rythme maximal (une activation tous les MIT) ;
 *   - les jobs en retard ne sont PAS abandonnes : ils continuent et
 *     penalisent les suivants (effet domino, comme sur un vrai systeme) ;
 *   - ordre de priorite en cas d'egalite (RM/DM) : ordre du tableau
 *     T_gate > T1 > T4 > T3 > T2 (surveillance avant decision) ;
 *   - mesure du temps de simulation avec clock_gettime.
 *
 * Compilation : gcc -O2 -Wall -Wextra -pthread -o milestone5 milestone5.c -lm
 *
 * Utilisation :
 *   ./milestone5                    phase 1 + phase 2 (N=10, 15, 16) + balayage
 *   ./milestone5 phase1             scenario nominal (D = T, 1 vol)
 *   ./milestone5 phase2 [N ...]     scenario de stress (deadlines contraintes D < T)
 *   ./milestone5 sweep              balayage N=1..25 (premier echec par politique)
 *   options : --dset nominal|stress jeu de deadlines utilise par phase2/sweep
 *             --model est|max       couts C : estimes (Table 5.24) ou Cmax mesures (M3)
 *             --gantt MS            largeur du diagramme texte (defaut 100 ms)
 *             --csv DIR             exporte CSV (segments, jobs, resume, balayage) pour
 *                                   plot_milestone5.py
 */
#define _POSIX_C_SOURCE 200809L
#include <math.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define NT 5
#define TICK_US 10                       /* 1 tick = 10 us            */
#define TICKS_PER_MS (1000 / TICK_US)    /* 100 ticks par ms          */
#define HORIZON_MS 5000                  /* 5 hyperperiodes (1000 ms) */
#define HORIZON (HORIZON_MS * TICKS_PER_MS)
#define QMAX 4096                        /* jobs en attente par tache */

typedef enum { RM, DM, EDF, NPOL } Policy;
static const char *POL_NAME[NPOL] = {"RM", "DM", "EDF"};

typedef struct {
    const char *name;
    const char *type;
    double c_est_ms;   /* C estime (Table 5.24)        */
    double c_max_ms;   /* C max mesure (milestones 3/4) */
    int    t_ms;       /* periode ou MIT                */
    int    d_ms;       /* deadline relative nominale (D = T)      */
    int    d_stress_ms;/* deadline relative du scenario de stress  */
} TaskDef;

/* Ordre = ordre de departage des egalites pour RM/DM */
static const TaskDef BASE[NT] = {
    {"T_gate", "sporadique", 0.5, 0.214,  50,  50,  30},  /* porte perdue : reaffecter vite   */
    {"T1",     "periodique", 1.0, 2.525, 100, 100,  80},  /* surveillance des vols            */
    {"T4",     "sporadique", 1.0, 0.784, 100, 100,  40},  /* decision a prendre rapidement    */
    {"T3",     "sporadique", 0.1, 0.031, 200, 200, 100},  /* prediction IA                    */
    {"T2",     "periodique", 2.0, 1.521, 500, 500,  60},  /* alerte file de securite          */
};
/* Scenario de stress : les taches liees a la correspondance (porte, decision,
 * alerte securite) ont des deadlines relatives plus courtes que leur periode
 * (D < T). Les periodes sont inchangees : l'ordre RM (par T) n'est donc plus
 * l'ordre DM (par D). */

typedef struct { long c, t, d; } Task;   /* en ticks */

typedef struct { long rel, dl, rem; int late; } Job;
typedef struct { int task; long rel, dl, fin; } JobRec;   /* journal des jobs termines */
#define LOGMAX 20000

typedef struct {
    Policy pol;
    Task   ts[NT];
    /* resultats */
    long   jobs[NT], missed[NT], max_resp[NT], preempt[NT];
    long   busy, horizon;
    long   first_miss_tick;     /* -1 si aucun */
    signed char *run;           /* tache executee a chaque tick (-1 = repos) */
    JobRec *log; long nlog;     /* jobs termines (pour les graphiques)      */
    double sim_us;              /* duree de la simulation (clock_gettime) */
} Sim;

/* --------------------------------------------------------------------- */
static void build_tasks(Task *ts, int N, int use_max, int stress)
{
    for (int i = 0; i < NT; i++) {
        double c = use_max ? BASE[i].c_max_ms : BASE[i].c_est_ms;
        ts[i].c = (long)ceil(c * N * TICKS_PER_MS - 1e-9);
        ts[i].t = (long)BASE[i].t_ms * TICKS_PER_MS;
        ts[i].d = (long)(stress ? BASE[i].d_stress_ms : BASE[i].d_ms) * TICKS_PER_MS;
    }
}

static double utilisation(const Task *ts)
{
    double u = 0;
    for (int i = 0; i < NT; i++) u += (double)ts[i].c / ts[i].t;
    return u;
}

/* priorite fixe : cle plus petite = plus prioritaire (puis indice) */
static long fixed_key(const Task *t, Policy p) { return p == RM ? t->t : t->d; }

/* --------------------------------------------------------------------- */
static void *simulate(void *arg)
{
    Sim *s = (Sim *)arg;
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    static __thread Job q[NT][QMAX];
    int head[NT] = {0}, cnt[NT] = {0};
    int prev = -1;                         /* tache executee au tick precedent */

    s->run = malloc(HORIZON);
    s->log = malloc(LOGMAX * sizeof(JobRec)); s->nlog = 0;
    s->horizon = HORIZON;
    s->first_miss_tick = -1;
    memset(s->jobs, 0, sizeof s->jobs);
    memset(s->missed, 0, sizeof s->missed);
    memset(s->max_resp, 0, sizeof s->max_resp);
    memset(s->preempt, 0, sizeof s->preempt);
    s->busy = 0;

    for (long t = 0; t < HORIZON; t++) {
        /* 1. activations */
        for (int i = 0; i < NT; i++)
            if (t % s->ts[i].t == 0 && cnt[i] < QMAX) {
                Job *j = &q[i][(head[i] + cnt[i]) % QMAX];
                j->rel = t; j->dl = t + s->ts[i].d; j->rem = s->ts[i].c; j->late = 0;
                cnt[i]++;
            }
        /* 2. detection des depassements d'echeance (jobs en attente) */
        for (int i = 0; i < NT; i++)
            for (int k = 0; k < cnt[i]; k++) {
                Job *j = &q[i][(head[i] + k) % QMAX];
                if (t >= j->dl && !j->late) {
                    j->late = 1; s->missed[i]++;
                    if (s->first_miss_tick < 0) s->first_miss_tick = t;
                }
            }
        /* 3. election : premier job de chaque tache, FIFO intra-tache */
        int best = -1;
        for (int i = 0; i < NT; i++) {
            if (!cnt[i]) continue;
            if (best < 0) { best = i; continue; }
            const Job *a = &q[i][head[i]], *b = &q[best][head[best]];
            int better;
            if (s->pol == EDF)
                better = a->dl < b->dl || (a->dl == b->dl && a->rel < b->rel);
            else
                better = fixed_key(&s->ts[i], s->pol) < fixed_key(&s->ts[best], s->pol);
            if (better) best = i;
        }
        /* 4. execution d'un tick */
        s->run[t] = (signed char)best;
        if (prev >= 0 && best != prev && cnt[prev] > 0 && q[prev][head[prev]].rem > 0)
            s->preempt[prev]++;            /* prev interrompue avant la fin */
        if (best >= 0) {
            Job *j = &q[best][head[best]];
            j->rem--; s->busy++;
            if (j->rem == 0) {
                long resp = t + 1 - j->rel;
                if (resp > s->max_resp[best]) s->max_resp[best] = resp;
                if (t + 1 > j->dl && !j->late) { s->missed[best]++; if (s->first_miss_tick < 0) s->first_miss_tick = t; }
                s->jobs[best]++;
                if (s->nlog < LOGMAX) s->log[s->nlog++] = (JobRec){best, j->rel, j->dl, t + 1};
                head[best] = (head[best] + 1) % QMAX; cnt[best]--;
            }
        }
        prev = best;
    }
    clock_gettime(CLOCK_MONOTONIC, &t1);
    s->sim_us = (t1.tv_sec - t0.tv_sec) * 1e6 + (t1.tv_nsec - t0.tv_nsec) / 1e3;
    return NULL;
}

/* --------------------------------------------------------------------- */
/* Analyse de temps de reponse (priorites fixes) : R = C + sum ceil(R/Tj) Cj  */
static double rta(const Task *ts, Policy p, int i, int *ok)
{
    long r = ts[i].c, prev = 0;
    while (r != prev && r <= 10 * ts[i].d) {
        prev = r;
        long w = ts[i].c;
        for (int j = 0; j < NT; j++) {
            if (j == i) continue;
            long kj = fixed_key(&ts[j], p), ki = fixed_key(&ts[i], p);
            int hp = kj < ki || (kj == ki && j < i);
            if (hp) w += ((prev + ts[j].t - 1) / ts[j].t) * ts[j].c;
        }
        r = w;
    }
    *ok = (r <= ts[i].d);
    return (double)r / TICKS_PER_MS;
}

/* --------------------------------------------------------------------- */
static void print_task_table(const Task *ts, int N, int use_max)
{
    printf("  %-7s %-11s %9s %8s %8s %9s\n", "Tache", "Type", "C (ms)", "T/MIT", "D (ms)", "U_i");
    for (int i = 0; i < NT; i++)
        printf("  %-7s %-11s %9.3f %8d %8d %8.4f\n", BASE[i].name, BASE[i].type,
               (double)ts[i].c / TICKS_PER_MS, BASE[i].t_ms, BASE[i].d_ms,
               (double)ts[i].c / ts[i].t);
    printf("  Charge U = %.4f  (N = %d vol(s), couts %s)\n", utilisation(ts), N,
           use_max ? "Cmax mesures" : "estimes");
}

/* Critere de la demande processeur (exact pour EDF, activations synchrones, D <= T) :
 * pour tout t = k*T_i + D_i <= hyperperiode : sum_i (floor((t-D_i)/T_i)+1) * C_i <= t */
static int edf_dbf_ok(const Task *ts, double *worst_ratio)
{
    const long L = 1000L * TICKS_PER_MS;
    int ok = 1; *worst_ratio = 0;
    for (int i = 0; i < NT; i++)
        for (long t = ts[i].d; t <= L; t += ts[i].t) {
            long dem = 0;
            for (int j = 0; j < NT; j++)
                if (t >= ts[j].d) dem += ((t - ts[j].d) / ts[j].t + 1) * ts[j].c;
            double r = (double)dem / t;
            if (r > *worst_ratio) *worst_ratio = r;
            if (dem > t) ok = 0;
        }
    return ok;
}

static void print_theory(const Task *ts)
{
    double u = utilisation(ts), dens = 0;
    int d_eq_t = 1;
    for (int i = 0; i < NT; i++) { dens += (double)ts[i].c / ts[i].d; if (ts[i].d != ts[i].t) d_eq_t = 0; }
    double ll = NT * (pow(2.0, 1.0 / NT) - 1.0);
    printf("  Tests d'ordonnancabilite :\n");
    double wr; int dbf = edf_dbf_ok(ts, &wr);
    printf("    EDF : U = %.4f, demande max/t = %.3f (critere de la demande processeur) -> %s\n",
           u, wr, dbf ? "ordonnancable" : "NON ordonnancable");
    if (d_eq_t)
        printf("    RM  (Liu-Layland): U = %.4f %s %.4f      -> %s\n", u, u <= ll ? "<=" : ">", ll,
               u <= ll ? "ordonnancable (condition suffisante)" : "test inconclusif (suffisant seulement)");
    else
        printf("    RM  (Liu-Layland): non applicable (D < T pour au moins une tache) ; densite sum C/D = %.3f\n", dens);
    for (int p = RM; p <= DM; p++) {
        printf("    %s analyse de temps de reponse (WCRT) :", POL_NAME[p]);
        int all = 1;
        for (int i = 0; i < NT; i++) {
            int ok; double r = rta(ts, (Policy)p, i, &ok);
            printf(" %s=%.2f%s", BASE[i].name, r, ok ? "" : "(!)");
            all &= ok;
        }
        printf("  -> %s\n", all ? "ordonnancable" : "NON ordonnancable");
    }
}

static void print_gantt(const Sim *s, int ms)
{
    int ticks = ms * TICKS_PER_MS;
    printf("  Diagramme %s (1 colonne = 1 ms, '#' >=50%% du ms, '+' partiel, '.' repos ;\n", POL_NAME[s->pol]);
    printf("  '|' = activation de la tache)\n");
    for (int i = 0; i < NT; i++) {
        printf("  %-7s ", BASE[i].name);
        for (int m = 0; m < ms; m++) {
            int n = 0;
            for (int k = 0; k < TICKS_PER_MS; k++) n += (s->run[m * TICKS_PER_MS + k] == i);
            char c = n * 2 >= TICKS_PER_MS ? '#' : (n ? '+' : '.');
            if ((m * TICKS_PER_MS) % s->ts[i].t == 0 && c == '.') c = '|';
            putchar(c);
        }
        putchar('\n');
    }
    printf("  %-7s ", "ms");
    for (int m = 0; m < ms; m++) putchar(m % 10 == 0 ? '0' + (m / 10) % 10 : ' ');
    printf("   (dizaines de ms)\n");
    (void)ticks;
}

static void export_csv(const Sim *s, const char *dir, const char *tag)
{
    char path[512];
    snprintf(path, sizeof path, "%s/gantt_%s_%s.csv", dir, tag, POL_NAME[s->pol]);
    FILE *f = fopen(path, "w");
    if (!f) { perror(path); return; }
    fprintf(f, "task,start_ms,end_ms\n");
    long start = 0; int cur = s->run[0];
    for (long t = 1; t <= s->horizon; t++) {
        int v = t < s->horizon ? s->run[t] : -2;
        if (v != cur) {
            if (cur >= 0 && start < 2000 * TICKS_PER_MS)
                fprintf(f, "%s,%.2f,%.2f\n", BASE[cur].name, (double)start / TICKS_PER_MS, (double)t / TICKS_PER_MS);
            start = t; cur = v;
        }
    }
    fclose(f);
}

static void export_jobs_summary(const Sim *s, const char *dir, const char *tag)
{
    char path[512];
    snprintf(path, sizeof path, "%s/jobs_%s_%s.csv", dir, tag, POL_NAME[s->pol]);
    FILE *f = fopen(path, "w");
    if (f) {
        fprintf(f, "task,release_ms,deadline_ms,finish_ms,late\n");
        for (long k = 0; k < s->nlog; k++) {
            const JobRec *r = &s->log[k];
            if (r->rel >= 1000L * TICKS_PER_MS) continue;
            fprintf(f, "%s,%.2f,%.2f,%.2f,%d\n", BASE[r->task].name, (double)r->rel / TICKS_PER_MS,
                    (double)r->dl / TICKS_PER_MS, (double)r->fin / TICKS_PER_MS, r->fin > r->dl);
        }
        fclose(f);
    }
    snprintf(path, sizeof path, "%s/summary_%s_%s.csv", dir, tag, POL_NAME[s->pol]);
    f = fopen(path, "w");
    if (f) {
        fprintf(f, "task,jobs,missed,rmax_ms,d_ms,preempt\n");
        for (int i = 0; i < NT; i++)
            fprintf(f, "%s,%ld,%ld,%.2f,%.2f,%ld\n", BASE[i].name, s->jobs[i], s->missed[i],
                    (double)s->max_resp[i] / TICKS_PER_MS, (double)s->ts[i].d / TICKS_PER_MS, s->preempt[i]);
        fclose(f);
    }
}

/* --------------------------------------------------------------------- */
static void run_all(Sim sims[NPOL], int N, int use_max, int stress)
{
    pthread_t th[NPOL];
    for (int p = 0; p < NPOL; p++) {
        memset(&sims[p], 0, sizeof(Sim));
        sims[p].pol = (Policy)p;
        build_tasks(sims[p].ts, N, use_max, stress);
        if (pthread_create(&th[p], NULL, simulate, &sims[p]) != 0) { perror("pthread_create"); exit(1); }
    }
    for (int p = 0; p < NPOL; p++) pthread_join(th[p], NULL);
}

static void print_results(const Sim sims[NPOL])
{
    printf("  %-7s |", "Tache");
    for (int p = 0; p < NPOL; p++) printf(" %-3s: jobs  manq. Rmax(ms) preempt |", POL_NAME[p]);
    putchar('\n');
    for (int i = 0; i < NT; i++) {
        printf("  %-7s |", BASE[i].name);
        for (int p = 0; p < NPOL; p++)
            printf("      %5ld %5ld %9.2f %7ld |", sims[p].jobs[i], sims[p].missed[i],
                   (double)sims[p].max_resp[i] / TICKS_PER_MS, sims[p].preempt[i]);
        putchar('\n');
    }
    printf("  %-7s |", "TOTAL");
    for (int p = 0; p < NPOL; p++) {
        long m = 0, j = 0, pr = 0;
        for (int i = 0; i < NT; i++) { m += sims[p].missed[i]; j += sims[p].jobs[i]; pr += sims[p].preempt[i]; }
        printf("      %5ld %5ld %9s %7ld |", j, m, "", pr);
    }
    printf("\n  CPU occupe :");
    for (int p = 0; p < NPOL; p++)
        printf("  %s %.2f%%", POL_NAME[p], 100.0 * sims[p].busy / sims[p].horizon);
    printf("   | temps de simulation :");
    for (int p = 0; p < NPOL; p++) printf("  %s %.0f us", POL_NAME[p], sims[p].sim_us);
    putchar('\n');
}

static long total_missed(const Sim *s) { long m = 0; for (int i = 0; i < NT; i++) m += s->missed[i]; return m; }
static void free_all(Sim sims[NPOL]) { for (int p = 0; p < NPOL; p++) { free(sims[p].run); free(sims[p].log); } }

/* --------------------------------------------------------------------- */
static void scenario(const char *title, int N, int use_max, int stress, int gantt_ms, const char *csv_dir, const char *tag)
{
    Sim sims[NPOL];
    printf("\n==============================================================\n");
    printf(" %s\n", title);
    printf("==============================================================\n");
    run_all(sims, N, use_max, stress);
    print_task_table(sims[0].ts, N, use_max);
    print_theory(sims[0].ts);
    printf("\n  Resultats de simulation (%d ms, %d hyperperiodes de 1000 ms) :\n", HORIZON_MS, HORIZON_MS / 1000);
    print_results(sims);

    int same = 1;
    for (int p = 1; p < NPOL; p++) same &= (total_missed(&sims[p]) == total_missed(&sims[0]));
    printf("  -> Deadlines manquees : RM=%ld  DM=%ld  EDF=%ld%s\n", total_missed(&sims[RM]),
           total_missed(&sims[DM]), total_missed(&sims[EDF]),
           same ? "  (resultat identique pour les 3 politiques)" : "");
    if (gantt_ms > 0) for (int p = 0; p < NPOL; p++) { printf("\n"); print_gantt(&sims[p], gantt_ms); }
    if (csv_dir) for (int p = 0; p < NPOL; p++) { export_csv(&sims[p], csv_dir, tag); export_jobs_summary(&sims[p], csv_dir, tag); }
    free_all(sims);
}

static void sweep(int use_max, int stress, int nmax, const char *csv_dir)
{
    printf("\n==============================================================\n");
    printf(" Effet de l'augmentation de charge : N = 1..%d vols (couts %s, deadlines %s)\n", nmax,
           use_max ? "Cmax mesures" : "estimes", stress ? "contraintes D<T" : "nominales D=T");
    printf("==============================================================\n");
    printf("  %3s %7s | %6s %6s %6s | 1er depassement (ms)\n", "N", "U", "RM", "DM", "EDF");
    int first[NPOL] = {0, 0, 0};
    FILE *f = NULL;
    if (csv_dir) {
        char path[512]; snprintf(path, sizeof path, "%s/sweep_%s.csv", csv_dir, stress ? "stress" : "nominal");
        f = fopen(path, "w");
        if (f) fprintf(f, "N,U,RM,DM,EDF\n");
    }
    for (int N = 1; N <= nmax; N++) {
        Sim sims[NPOL];
        run_all(sims, N, use_max, stress);
        double u = utilisation(sims[0].ts);
        long m[NPOL];
        for (int p = 0; p < NPOL; p++) {
            m[p] = total_missed(&sims[p]);
            if (m[p] && !first[p]) first[p] = N;
        }
        printf("  %3d %7.4f | %6ld %6ld %6ld |", N, u, m[0], m[1], m[2]);
        for (int p = 0; p < NPOL; p++)
            if (sims[p].first_miss_tick >= 0) printf(" %s@%.1f", POL_NAME[p], (double)sims[p].first_miss_tick / TICKS_PER_MS);
        putchar('\n');
        if (f) fprintf(f, "%d,%.4f,%ld,%ld,%ld\n", N, u, m[0], m[1], m[2]);
        free_all(sims);
    }
    if (f) fclose(f);
    printf("\n  Premier N avec deadline manquee : RM=%d  DM=%d  EDF=%d  (0 = jamais jusqu'a N=%d)\n",
           first[RM], first[DM], first[EDF], nmax);
}

int main(int argc, char **argv)
{
    int use_max = 0, gantt_ms = 100, stress = 1;
    const char *csv_dir = NULL, *mode = NULL;
    int Ns[16], nN = 0;

    for (int a = 1; a < argc; a++) {
        if (!strcmp(argv[a], "--model") && a + 1 < argc) use_max = !strcmp(argv[++a], "max");
        else if (!strcmp(argv[a], "--dset") && a + 1 < argc) stress = strcmp(argv[++a], "nominal") != 0;
        else if (!strcmp(argv[a], "--gantt") && a + 1 < argc) gantt_ms = atoi(argv[++a]);
        else if (!strcmp(argv[a], "--csv") && a + 1 < argc) csv_dir = argv[++a];
        else if (!mode && (!strcmp(argv[a], "phase1") || !strcmp(argv[a], "phase2") || !strcmp(argv[a], "sweep"))) mode = argv[a];
        else if (atoi(argv[a]) > 0 && nN < 16) Ns[nN++] = atoi(argv[a]);
        else { fprintf(stderr, "argument inconnu : %s\n", argv[a]); return 1; }
    }
    if (gantt_ms > 400) gantt_ms = 400;
    if (!nN) { Ns[0] = 10; Ns[1] = 15; Ns[2] = 16; nN = 3; }

    printf("AI SMART AIRPORT - Milestone 5 : ordonnancement RM / DM / EDF\n");
    printf("(simulateur preemptif monoprocesseur, 1 tick = %d us)\n", TICK_US);

    if (!mode || !strcmp(mode, "phase1"))
        scenario("PHASE 1 - Scenario nominal : 1 vol, T = D, faible charge", 1, use_max, 0, gantt_ms, csv_dir, "phase1");
    if (!mode || !strcmp(mode, "phase2"))
        for (int k = 0; k < nN; k++) {
            char title[160], tag[32];
            snprintf(title, sizeof title, "PHASE 2 - Stress : N = %d vols simultanes (%s)", Ns[k],
                     stress ? "deadlines contraintes D < T" : "deadlines nominales D = T");
            snprintf(tag, sizeof tag, "phase2_N%d", Ns[k]);
            scenario(title, Ns[k], use_max, stress, gantt_ms > 0 ? 100 : 0, csv_dir, tag);
        }
    if (!mode || !strcmp(mode, "sweep")) sweep(use_max, stress, stress ? 25 : 40, csv_dir);
    return 0;
}
