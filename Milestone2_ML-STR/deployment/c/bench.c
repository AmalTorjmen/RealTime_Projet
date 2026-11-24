/*
 * bench.c - Mesure du temps d'inférence de risk_model_predict() (base du WCET expérimental).
 * Usage : ./bench [model_lr.txt] [nb_appels]
 *
 * Méthode : CLOCK_MONOTONIC, échauffement, chaque appel chronométré individuellement.
 * Le WCET retenu dans le rapport = max (ou p99) mesuré sur la machine cible, sous charge.
 * Remarque : le coût de clock_gettime() lui-même (~20-50 ns) est inclus dans la mesure.
 */
#define _POSIX_C_SOURCE 199309L
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#include "risk_model.h"

static int cmp(const void *a, const void *b)
{
    long x = *(const long *)a, y = *(const long *)b;
    return (x > y) - (x < y);
}

static long ns_now(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000L + t.tv_nsec;
}

int main(int argc, char **argv)
{
    const char *path = argc > 1 ? argv[1] : "model_lr.txt";
    long n = argc > 2 ? atol(argv[2]) : 100000;

    risk_model_t m;
    long t0 = ns_now();
    if (risk_model_load(&m, path) != 0) {
        fprintf(stderr, "Erreur : impossible de charger %s\n", path);
        return 1;
    }
    long load_ns = ns_now() - t0;

    double x[RISK_N_FEATURES] = {20, 35, 35, 450, 120, 10, 1, 1, 7.0};
    volatile double sink = 0.0;

    for (int i = 0; i < 10000; i++) { /* échauffement */
        x[RISK_DELAY] = 20 + (i % 50);
        sink += risk_model_predict(&m, x);
    }

    long *t = malloc((size_t)n * sizeof *t);
    if (!t) return 1;
    for (long i = 0; i < n; i++) {
        x[RISK_DELAY] = 20.0 + (double)(i % 50); /* l'entrée varie : le compilateur ne peut pas tout hisser */
        long s = ns_now();
        sink += risk_model_predict(&m, x);
        t[i] = ns_now() - s;
    }
    qsort(t, (size_t)n, sizeof *t, cmp);

    printf("Chargement du modèle (une seule fois) : %.3f ms\n", (double)load_ns / 1e6);
    printf("Inférence sur %ld appels (ns) :\n", n);
    printf("  min=%ld  médiane=%ld  p99=%ld  p99.9=%ld  max=%ld\n", t[0], t[n / 2],
           t[(long)(0.99 * (double)n)], t[(long)(0.999 * (double)n)], t[n - 1]);
    free(t);
    (void)sink;
    return 0;
}
