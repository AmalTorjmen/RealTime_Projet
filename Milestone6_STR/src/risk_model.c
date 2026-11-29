#include "risk_model.h"

#include <math.h>
#include <stdio.h>
#include <string.h>

/* Lit "<mot-clé> v0 v1 ... v(n-1)" */
static int read_vector(FILE *f, const char *key, double *out, int n)
{
    char word[64];
    if (fscanf(f, "%63s", word) != 1 || strcmp(word, key) != 0)
        return -1;
    for (int i = 0; i < n; i++)
        if (fscanf(f, "%lf", &out[i]) != 1)
            return -1;
    return 0;
}

int risk_model_load(risk_model_t *m, const char *path)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return -1;

    char word[64];
    int n = 0, rc = -1;

    if (fscanf(f, "%63s", word) != 1 || strcmp(word, "RISK_MODEL_V1") != 0)
        goto end;
    if (fscanf(f, "%63s %d", word, &n) != 2 || strcmp(word, "n_features") != 0 ||
        n != RISK_N_FEATURES)
        goto end;

    /* ligne "features a b c ..." : on saute les noms */
    if (fscanf(f, "%63s", word) != 1 || strcmp(word, "features") != 0)
        goto end;
    for (int i = 0; i < n; i++)
        if (fscanf(f, "%63s", word) != 1)
            goto end;

    if (read_vector(f, "mean", m->mean, n) != 0)
        goto end;
    if (read_vector(f, "scale", m->scale, n) != 0)
        goto end;
    if (read_vector(f, "weights", m->weights, n) != 0)
        goto end;
    if (fscanf(f, "%63s %lf", word, &m->bias) != 2 || strcmp(word, "bias") != 0)
        goto end;

    for (int i = 0; i < n; i++)
        if (m->scale[i] == 0.0)
            goto end; /* évite une division par zéro à l'inférence */

    rc = 0;
end:
    fclose(f);
    return rc;
}

double risk_model_predict(const risk_model_t *m, const double x[RISK_N_FEATURES])
{
    double z = m->bias;
    for (int i = 0; i < RISK_N_FEATURES; i++)
        z += m->weights[i] * ((x[i] - m->mean[i]) / m->scale[i]);
    return 1.0 / (1.0 + exp(-z));
}
