/*
 * predict_case.c - Teste le modèle LR sur UN cas saisi en ligne de commande (POSIX).
 *
 * Usage :
 *   ./predict_case model_lr.txt delay=20 n_connecting=35 time_remaining=35 \
 *        gate_distance=450 security_queue=120 security_rate=10 \
 *        buses_available=1 gate_changed=1 estimated_transfer=7
 *   (ou 9 valeurs positionnelles, dans l'ordre de risk_model.h)
 *
 * Code de retour : 0 normal (<0,5) | 1 à surveiller (>=0,5) | 2 critique (>=0,7) | 64+ erreur
 */
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "risk_model.h"

static const char *names[RISK_N_FEATURES] = {
    "delay", "n_connecting", "time_remaining", "gate_distance", "security_queue",
    "security_rate", "buses_available", "gate_changed", "estimated_transfer"};

static int parse_num(const char *s, double *out)
{
    char *end;
    *out = strtod(s, &end);
    return (end != s && *end == '\0') ? 0 : -1;
}

int main(int argc, char **argv)
{
    if (argc != 2 + RISK_N_FEATURES) {
        fprintf(stderr, "Usage : %s model_lr.txt <9 valeurs> | nom=valeur ...\nOrdre :", argv[0]);
        for (int i = 0; i < RISK_N_FEATURES; i++)
            fprintf(stderr, " %s", names[i]);
        fprintf(stderr, "\n");
        return 64;
    }

    risk_model_t m;
    if (risk_model_load(&m, argv[1]) != 0) {
        fprintf(stderr, "Erreur : impossible de charger %s\n", argv[1]);
        return 65;
    }

    double x[RISK_N_FEATURES];
    int set[RISK_N_FEATURES] = {0};
    for (int a = 2; a < argc; a++) {
        char *eq = strchr(argv[a], '=');
        int idx = a - 2;
        const char *val = argv[a];
        if (eq) { /* forme nom=valeur */
            idx = -1;
            for (int i = 0; i < RISK_N_FEATURES; i++)
                if ((size_t)(eq - argv[a]) == strlen(names[i]) &&
                    strncmp(argv[a], names[i], eq - argv[a]) == 0)
                    idx = i;
            val = eq + 1;
        }
        if (idx < 0 || set[idx] || parse_num(val, &x[idx]) != 0) {
            fprintf(stderr, "Erreur : argument invalide ou répété : %s\n", argv[a]);
            return 66;
        }
        set[idx] = 1;
    }
    for (int i = 0; i < RISK_N_FEATURES; i++)
        if (!set[i]) {
            fprintf(stderr, "Erreur : variable manquante : %s\n", names[i]);
            return 66;
        }

    printf("%-20s %10s %9s %9s %10s\n", "variable", "valeur", "z-score", "poids", "contrib.");
    double z = m.bias;
    for (int i = 0; i < RISK_N_FEATURES; i++) {
        double zs = (x[i] - m.mean[i]) / m.scale[i];
        double c = m.weights[i] * zs;
        z += c;
        printf("%-20s %10.3f %9.3f %9.3f %+10.3f\n", names[i], x[i], zs, m.weights[i], c);
    }
    printf("%-20s %10s %9s %9s %+10.3f\n", "biais", "", "", "", m.bias);

    double p = risk_model_predict(&m, x);
    int level = p >= 0.7 ? 2 : p >= 0.5 ? 1 : 0;
    printf("\nlogit z = %+.4f\nrisque de correspondance manquée = %.2f %% -> %s\n", z, 100.0 * p,
           level == 2 ? "CRITIQUE (priorité maximale)" : level == 1 ? "A SURVEILLER" : "normal");
    return level;
}
