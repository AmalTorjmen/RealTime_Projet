/*
 * test_risk.c - Vérifie que l'inférence C = inférence sklearn, puis simule le scénario TU701.
 * Usage : ./test_risk [model_lr.txt] [test_vectors.csv]
 */
#include <math.h>
#include <stdio.h>
#include <stdlib.h>

#include "risk_model.h"

int main(int argc, char **argv)
{
    const char *model_path = argc > 1 ? argv[1] : "model_lr.txt";
    const char *vec_path = argc > 2 ? argv[2] : "test_vectors.csv";

    risk_model_t m;
    if (risk_model_load(&m, model_path) != 0) {
        fprintf(stderr, "Erreur : impossible de charger %s\n", model_path);
        return 1;
    }
    printf("Modèle chargé depuis %s\n", model_path);

    /* --- 1. Comparaison C vs sklearn sur tout le jeu de test --- */
    FILE *f = fopen(vec_path, "r");
    if (!f) {
        fprintf(stderr, "Erreur : impossible d'ouvrir %s\n", vec_path);
        return 1;
    }
    char line[512];
    if (!fgets(line, sizeof line, f)) { /* en-tête */
        fclose(f);
        return 1;
    }

    long n = 0, label_mismatch = 0;
    double max_diff = 0.0, sum_diff = 0.0;
    double x[RISK_N_FEATURES], ref;
    while (fgets(line, sizeof line, f)) {
        char *p = line, *end;
        for (int i = 0; i < RISK_N_FEATURES; i++) {
            x[i] = strtod(p, &end);
            p = end + 1; /* saute la virgule */
        }
        ref = strtod(p, &end);
        double c = risk_model_predict(&m, x);
        double d = fabs(c - ref);
        if (d > max_diff) max_diff = d;
        sum_diff += d;
        if ((c >= 0.5) != (ref >= 0.5)) label_mismatch++;
        n++;
    }
    fclose(f);

    printf("\n[Validation C vs sklearn] %ld échantillons\n", n);
    printf("  écart max  = %.3e\n", max_diff);
    printf("  écart moyen= %.3e\n", sum_diff / (double)n);
    printf("  décisions différentes (seuil 0,5) : %ld\n", label_mismatch);
    int ok = (n > 0 && max_diff < 1e-6 && label_mismatch == 0);
    printf("  => %s\n", ok ? "OK : le C reproduit sklearn" : "ECHEC");

    /* --- 2. Scénario TU701 (valeurs d'exemple) --- */
    double tu701[RISK_N_FEATURES];
    tu701[RISK_DELAY] = 20;
    tu701[RISK_N_CONNECTING] = 35;
    tu701[RISK_TIME_REMAINING] = 35;
    tu701[RISK_GATE_DISTANCE] = 450;
    tu701[RISK_SECURITY_QUEUE] = 120;
    tu701[RISK_SECURITY_RATE] = 10;
    tu701[RISK_BUSES_AVAILABLE] = 1;
    tu701[RISK_GATE_CHANGED] = 1;
    tu701[RISK_ESTIMATED_TRANSFER] = 7.0; /* à remplacer par la valeur calculée par le système */
    double r = risk_model_predict(&m, tu701);
    printf("\n[TU701] risque de correspondance manquée = %.2f %% -> %s\n", 100.0 * r,
           r >= 0.7 ? "CRITIQUE (priorité maximale)" : r >= 0.5 ? "A SURVEILLER" : "normal");

    return ok ? 0 : 2;
}
