/*
 * risk_model.h - Inférence du risque de correspondance manquée (régression logistique)
 *
 * Utilisation (thread IA, T3) :
 *   1. risk_model_t m;  risk_model_load(&m, "model_lr.txt");   // UNE FOIS, avant de lancer les threads
 *   2. double x[RISK_N_FEATURES] = { ...valeurs BRUTES, dans l'ordre de risk_feature_names... };
 *      double p = risk_model_predict(&m, x);                    // temps constant, sans allocation
 *
 * risk_model_predict() est réentrante et thread-safe : elle ne modifie pas le modèle
 * (lecture seule) et n'utilise que la pile. Plusieurs threads peuvent l'appeler en
 * parallèle sans mutex, une fois le modèle chargé.
 */
#ifndef RISK_MODEL_H
#define RISK_MODEL_H

#define RISK_N_FEATURES 9

/* Ordre OBLIGATOIRE des variables d'entrée (identique à l'entraînement) */
enum {
    RISK_DELAY = 0,         /* retard du vol (min)                    */
    RISK_N_CONNECTING,      /* passagers en correspondance            */
    RISK_TIME_REMAINING,    /* temps restant avant le prochain vol    */
    RISK_GATE_DISTANCE,     /* distance entre portes (m)              */
    RISK_SECURITY_QUEUE,    /* taille de la file de sécurité          */
    RISK_SECURITY_RATE,     /* débit de la sécurité                   */
    RISK_BUSES_AVAILABLE,   /* bus disponibles                        */
    RISK_GATE_CHANGED,      /* 1 si la porte a changé, sinon 0        */
    RISK_ESTIMATED_TRANSFER /* temps de transfert estimé              */
};

typedef struct {
    double mean[RISK_N_FEATURES];    /* moyenne du StandardScaler       */
    double scale[RISK_N_FEATURES];   /* écart-type du StandardScaler    */
    double weights[RISK_N_FEATURES]; /* poids de la régression          */
    double bias;
} risk_model_t;

/* Charge le modèle depuis model_lr.txt. Retourne 0 si OK, -1 en cas d'erreur
 * (fichier absent, format invalide, nombre de variables différent). */
int risk_model_load(risk_model_t *m, const char *path);

/* x = valeurs BRUTES (non normalisées). Retourne la probabilité de correspondance
 * manquée dans [0,1]. Nombre d'opérations constant : 9 normalisations, 9 MAC, 1 exp. */
double risk_model_predict(const risk_model_t *m, const double x[RISK_N_FEATURES]);

#endif /* RISK_MODEL_H */
