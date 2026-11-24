#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <math.h>
#include <errno.h>

/* ============================================================
   AI SMART AIRPORT - MILESTONE 1
   Simulation POSIX avec 6 threads
   Scenario : vol AF432
   ============================================================ */

#define NB_GATES 3
#define INITIAL_BUSES 4
#define QUEUE_CAPACITY 16
#define NB_EVENTS 3

#define DEBOARDING_TIME 10.0
#define WALKING_TIME 6.0
#define SECURITY_CAPACITY 10.0
#define CONNECTION_MARGIN 15.0

typedef enum {
    GATE_FREE,
    GATE_OCCUPIED,
    GATE_UNAVAILABLE
} GateState;

typedef enum {
    EVENT_DELAY,
    EVENT_GATE_FAILURE,
    EVENT_SECURITY_QUEUE
} EventType;

typedef enum {
    ACTION_NORMAL,
    ACTION_REASSIGN_GATE,
    ACTION_HIGH_PRIORITY,
    ACTION_RESERVE_BUS
} ActionType;

typedef enum {
    MSG_EVENT,
    MSG_CONTEXT,
    MSG_PREDICTION,
    MSG_DECISION,
    MSG_RESULT,
    MSG_STOP
} MessageType;

typedef struct {
    char id[8];
    GateState state;
} Gate;

typedef struct {
    char flight_code[16];
    double scheduled_arrival;       /* minutes depuis minuit */
    double delay;
    int passengers;
    int connecting_passengers;
    double next_flight_departure;   /* minutes depuis minuit */
    int security_queue;
    int buses;
    Gate gates[NB_GATES];
    int current_gate;
    pthread_mutex_t mutex;
} Airport;

typedef struct {
    EventType type;
    int value;
    char description[128];
} AirportEvent;

/* Instantane de l'etat au moment ou T2 traite l'evenement.
   Evite que T3 lise un etat deja modifie par un evenement suivant. */
typedef struct {
    AirportEvent event;
    double estimated_arrival;
    double deadline;
    int security_queue;
    int gate_failure;
} EventContext;

typedef struct {
    double risk;
    double eta;
    double deadline;
    double margin;
} Prediction;

typedef struct {
    ActionType action;
    char description[128];
} Decision;

typedef struct {
    int event_number;
    char event_description[128];
    char decision_description[128];
    double risk;
    double eta;
    double deadline;
    double margin;
    char gate_id[8];
    int gate_reassigned;
    int bus_reserved;
    int buses_remaining;
    double processing_time_ms;
} MonitoringResult;

typedef struct {
    MessageType type;
    AirportEvent event;
    EventContext context;
    Prediction prediction;
    Decision decision;
    MonitoringResult result;
} Message;

typedef struct {
    Message messages[QUEUE_CAPACITY];
    int head;
    int tail;
    int count;
    pthread_mutex_t mutex;
    sem_t items;
} MessageQueue;

/* -------------------- Etat global -------------------- */

static Airport airport;
static MessageQueue event_queue;
static MessageQueue context_queue;
static MessageQueue prediction_queue;
static MessageQueue decision_queue;
static MessageQueue monitoring_queue;

static sem_t buses_available;
static pthread_mutex_t print_mutex;
static double simulation_start;

/* -------------------- Fonctions utilitaires -------------------- */

static double time_to_minutes(int hours, int minutes)
{
    return hours * 60.0 + minutes;
}

static void format_clock(double total_minutes, char *buffer, size_t size)
{
    int value = (int)lround(total_minutes);
    int hours = (value / 60) % 24;
    int minutes = value % 60;
    snprintf(buffer, size, "%02d:%02d", hours, minutes);
}

static double current_time_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1000000.0;
}

static void log_stage(const char *thread_name, const char *message)
{
    pthread_mutex_lock(&print_mutex);
    printf("  %-29s | %s\n", thread_name, message);
    fflush(stdout);
    pthread_mutex_unlock(&print_mutex);
}

static void print_separator(void)
{
    puts("--------------------------------------------------------------------------");
}

/* -------------------- Files de messages -------------------- */

static void queue_init(MessageQueue *queue)
{
    queue->head = 0;
    queue->tail = 0;
    queue->count = 0;

    if (pthread_mutex_init(&queue->mutex, NULL) != 0 ||
        sem_init(&queue->items, 0, 0) != 0) {
        perror("Initialisation de file");
        exit(EXIT_FAILURE);
    }
}

static void queue_push(MessageQueue *queue, const Message *message)
{
    pthread_mutex_lock(&queue->mutex);

    if (queue->count >= QUEUE_CAPACITY) {
        pthread_mutex_unlock(&queue->mutex);
        fprintf(stderr, "ERREUR : file de messages pleine.\n");
        exit(EXIT_FAILURE);
    }

    queue->messages[queue->tail] = *message;
    queue->tail = (queue->tail + 1) % QUEUE_CAPACITY;
    queue->count++;

    pthread_mutex_unlock(&queue->mutex);
    sem_post(&queue->items);
}

static Message queue_pop(MessageQueue *queue)
{
    Message message;

    while (sem_wait(&queue->items) == -1) {
        if (errno != EINTR) {
            perror("sem_wait");
            exit(EXIT_FAILURE);
        }
    }

    pthread_mutex_lock(&queue->mutex);

    message = queue->messages[queue->head];
    queue->head = (queue->head + 1) % QUEUE_CAPACITY;
    queue->count--;

    pthread_mutex_unlock(&queue->mutex);
    return message;
}

static Message stop_message(void)
{
    Message message;
    memset(&message, 0, sizeof(message));
    message.type = MSG_STOP;
    return message;
}

/* -------------------- Initialisation -------------------- */

static void init_system(void)
{
    memset(&airport, 0, sizeof(airport));

    strcpy(airport.flight_code, "AF432");
    airport.scheduled_arrival = time_to_minutes(14, 30);
    airport.delay = 0;
    airport.passengers = 180;
    airport.connecting_passengers = 28;
    airport.next_flight_departure = time_to_minutes(15, 25);
    airport.security_queue = 30;
    airport.buses = INITIAL_BUSES;

    strcpy(airport.gates[0].id, "B06");
    airport.gates[0].state = GATE_OCCUPIED;

    strcpy(airport.gates[1].id, "B08");
    airport.gates[1].state = GATE_FREE;

    strcpy(airport.gates[2].id, "B10");
    airport.gates[2].state = GATE_FREE;

    airport.current_gate = 0;

    if (pthread_mutex_init(&airport.mutex, NULL) != 0 ||
        pthread_mutex_init(&print_mutex, NULL) != 0) {
        perror("pthread_mutex_init");
        exit(EXIT_FAILURE);
    }

    queue_init(&event_queue);
    queue_init(&context_queue);
    queue_init(&prediction_queue);
    queue_init(&decision_queue);
    queue_init(&monitoring_queue);

    if (sem_init(&buses_available, 0, INITIAL_BUSES) != 0) {
        perror("sem_init buses_available");
        exit(EXIT_FAILURE);
    }

    simulation_start = current_time_ms();
}

/* ============================================================
   T1 - EVENT GENERATOR & FLIGHT MONITOR
   ============================================================ */

static void *event_generator(void *arg)
{
    (void)arg;

    const AirportEvent events[NB_EVENTS] = {
        { EVENT_DELAY, 15,
          "Retard du vol AF432 de 15 minutes" },
        { EVENT_GATE_FAILURE, 0,
          "Panne de la porte B06" },
        { EVENT_SECURITY_QUEUE, 100,
          "File de securite portee a 100 passagers" }
    };

    log_stage("T1 | Event Generator", "Thread demarre.");

    for (int i = 0; i < NB_EVENTS; i++) {
        Message message;
        memset(&message, 0, sizeof(message));
        message.type = MSG_EVENT;
        message.event = events[i];
        queue_push(&event_queue, &message);

        char line[180];
        snprintf(line, sizeof(line), "Evenement %d emis : %s",
                 i + 1, events[i].description);
        log_stage("T1 | Event Generator", line);
    }

    Message stop = stop_message();
    queue_push(&event_queue, &stop);

    log_stage("T1 | Event Generator", "Generation terminee.");
    return NULL;
}

/* ============================================================
   T2 - EVENT MANAGER
   ============================================================ */

static void *event_manager(void *arg)
{
    (void)arg;
    int event_number = 0;

    log_stage("T2 | Event Manager", "Thread demarre.");

    while (1) {
        Message incoming = queue_pop(&event_queue);

        if (incoming.type == MSG_STOP) {
            Message stop = stop_message();
            queue_push(&context_queue, &stop);
            break;
        }

        event_number++;

        EventContext context;
        memset(&context, 0, sizeof(context));
        context.event = incoming.event;

        pthread_mutex_lock(&airport.mutex);

        switch (incoming.event.type) {
            case EVENT_DELAY:
                airport.delay = incoming.event.value;
                break;

            case EVENT_GATE_FAILURE:
                airport.gates[airport.current_gate].state =
                    GATE_UNAVAILABLE;
                context.gate_failure = 1;
                break;

            case EVENT_SECURITY_QUEUE:
                airport.security_queue = incoming.event.value;
                break;
        }

        /* Copie coherente de l'etat pour cet evenement */
        context.estimated_arrival =
            airport.scheduled_arrival + airport.delay;

        context.deadline =
            airport.next_flight_departure - CONNECTION_MARGIN;

        context.security_queue = airport.security_queue;

        pthread_mutex_unlock(&airport.mutex);

        char line[180];
        snprintf(line, sizeof(line), "Evenement %d applique a l'etat de l'aeroport.",
                 event_number);
        log_stage("T2 | Event Manager", line);

        Message outgoing;
        memset(&outgoing, 0, sizeof(outgoing));
        outgoing.type = MSG_CONTEXT;
        outgoing.context = context;
        queue_push(&context_queue, &outgoing);
    }

    log_stage("T2 | Event Manager", "Traitement des evenements termine.");
    return NULL;
}

/* ============================================================
   T3 - AI PREDICTOR
   ============================================================ */

static void *ai_predictor(void *arg)
{
    (void)arg;
    int event_number = 0;

    log_stage("T3 | AI Predictor", "Thread demarre.");

    while (1) {
        Message incoming = queue_pop(&context_queue);

        if (incoming.type == MSG_STOP) {
            Message stop = stop_message();
            queue_push(&prediction_queue, &stop);
            break;
        }

        event_number++;

        EventContext context = incoming.context;
        Prediction prediction;

        double security_wait =
            (double)context.security_queue / SECURITY_CAPACITY;

        prediction.eta =
            context.estimated_arrival +
            DEBOARDING_TIME +
            WALKING_TIME +
            security_wait;

        prediction.deadline = context.deadline;
        prediction.margin = prediction.deadline - prediction.eta;

        /* Estimation heuristique du risque par fonction sigmoide */
        prediction.risk =
            1.0 / (1.0 + exp(prediction.margin / 4.0));

        Message outgoing;
        memset(&outgoing, 0, sizeof(outgoing));
        outgoing.type = MSG_PREDICTION;
        outgoing.context = context;
        outgoing.prediction = prediction;
        queue_push(&prediction_queue, &outgoing);

        char eta_text[8];
        format_clock(prediction.eta, eta_text, sizeof(eta_text));

        char line[180];
        snprintf(line, sizeof(line),
                 "Evenement %d | ETA %s | Risque %.2f%%",
                 event_number, eta_text, prediction.risk * 100.0);
        log_stage("T3 | AI Predictor", line);
    }

    log_stage("T3 | AI Predictor", "Predictions terminees.");
    return NULL;
}

/* ============================================================
   T4 - INTELLIGENT SCHEDULER
   ============================================================ */

static void *intelligent_scheduler(void *arg)
{
    (void)arg;

    log_stage("T4 | Intelligent Scheduler", "Thread demarre.");

    while (1) {
        Message incoming = queue_pop(&prediction_queue);

        if (incoming.type == MSG_STOP) {
            Message stop = stop_message();
            queue_push(&decision_queue, &stop);
            break;
        }

        Decision decision;
        memset(&decision, 0, sizeof(decision));

        /* La panne de porte ne declenche une reaffectation
           que pour l'evenement qui signale cette panne. */
        if (incoming.context.gate_failure) {
            decision.action = ACTION_REASSIGN_GATE;
            strcpy(decision.description, "Reaffectation de porte");
        } else if (incoming.prediction.risk >= 0.70) {
            decision.action = ACTION_RESERVE_BUS;
            strcpy(decision.description, "Risque critique : reserver un bus");
        } else if (incoming.prediction.risk >= 0.50) {
            decision.action = ACTION_HIGH_PRIORITY;
            strcpy(decision.description, "Risque eleve : surveillance prioritaire");
        } else {
            decision.action = ACTION_NORMAL;
            strcpy(decision.description, "Risque faible : traitement normal");
        }

        Message outgoing = incoming;
        outgoing.type = MSG_DECISION;
        outgoing.decision = decision;
        queue_push(&decision_queue, &outgoing);

        log_stage("T4 | Intelligent Scheduler", decision.description);
    }

    log_stage("T4 | Intelligent Scheduler", "Ordonnancement termine.");
    return NULL;
}

/* ============================================================
   T5 - DECISION & RESOURCE MANAGER
   ============================================================ */

static void *decision_resource_manager(void *arg)
{
    (void)arg;
    int event_number = 0;

    log_stage("T5 | Resource Manager", "Thread demarre.");

    while (1) {
        Message incoming = queue_pop(&decision_queue);

        if (incoming.type == MSG_STOP) {
            Message stop = stop_message();
            queue_push(&monitoring_queue, &stop);
            break;
        }

        event_number++;

        double start = current_time_ms();

        MonitoringResult result;
        memset(&result, 0, sizeof(result));

        result.event_number = event_number;
        result.risk = incoming.prediction.risk;
        result.eta = incoming.prediction.eta;
        result.deadline = incoming.prediction.deadline;
        result.margin = incoming.prediction.margin;

        snprintf(result.event_description,
                 sizeof(result.event_description), "%s",
                 incoming.context.event.description);

        snprintf(result.decision_description,
                 sizeof(result.decision_description), "%s",
                 incoming.decision.description);

        pthread_mutex_lock(&airport.mutex);

        if (incoming.decision.action == ACTION_REASSIGN_GATE) {
            int new_gate = -1;

            for (int i = 0; i < NB_GATES; i++) {
                if (airport.gates[i].state == GATE_FREE) {
                    new_gate = i;
                    break;
                }
            }

            if (new_gate >= 0) {
                airport.current_gate = new_gate;
                airport.gates[new_gate].state = GATE_OCCUPIED;
                result.gate_reassigned = 1;
            }
        }

        snprintf(result.gate_id, sizeof(result.gate_id), "%s",
                 airport.gates[airport.current_gate].id);

        pthread_mutex_unlock(&airport.mutex);

        if (incoming.decision.action == ACTION_RESERVE_BUS) {
            if (sem_trywait(&buses_available) == 0) {
                pthread_mutex_lock(&airport.mutex);

                if (airport.buses > 0) {
                    airport.buses--;
                    result.bus_reserved = 1;
                } else {
                    sem_post(&buses_available);
                }

                pthread_mutex_unlock(&airport.mutex);
            }
        }

        pthread_mutex_lock(&airport.mutex);
        result.buses_remaining = airport.buses;
        pthread_mutex_unlock(&airport.mutex);

        result.processing_time_ms = current_time_ms() - start;

        Message outgoing;
        memset(&outgoing, 0, sizeof(outgoing));
        outgoing.type = MSG_RESULT;
        outgoing.result = result;
        queue_push(&monitoring_queue, &outgoing);

        if (result.gate_reassigned) {
            char line[100];
            snprintf(line, sizeof(line), "Porte reaffectee : %s",
                     result.gate_id);
            log_stage("T5 | Resource Manager", line);
        } else if (result.bus_reserved) {
            log_stage("T5 | Resource Manager", "Un bus a ete reserve.");
        } else {
            log_stage("T5 | Resource Manager", "Ressources verifiees.");
        }
    }

    log_stage("T5 | Resource Manager", "Gestion des ressources terminee.");
    return NULL;
}

/* ============================================================
   T6 - MONITORING & RESULTS
   ============================================================ */

static void print_results_table(const MonitoringResult results[],
                                int count)
{
    puts("\n");
    print_separator();
    puts("                    RAPPORT FINAL DE SIMULATION");
    print_separator();

    printf("%-3s | %-12s | %-7s | %-7s | %-7s | %-8s | %-7s\n",
           "No", "ETA", "Marge", "Risque", "Porte", "Bus", "Latence");
    print_separator();

    for (int i = 0; i < count; i++) {
        char eta_text[8];
        format_clock(results[i].eta, eta_text, sizeof(eta_text));

        char margin_text[16];
        snprintf(margin_text, sizeof(margin_text), "%+.0f min",
                 results[i].margin);

        char bus_text[8];
        snprintf(bus_text, sizeof(bus_text), "%s",
                 results[i].bus_reserved ? "OUI" : "NON");

        printf("%-3d | %-12s | %-7s | %6.2f%% | %-7s | %-8s | %5.3fms\n",
               results[i].event_number,
               eta_text,
               margin_text,
               results[i].risk * 100.0,
               results[i].gate_id,
               bus_text,
               results[i].processing_time_ms);
    }

    print_separator();
    puts("\nDETAIL DES EVENEMENTS ET DES DECISIONS");

    for (int i = 0; i < count; i++) {
        printf("\n[%d] %s\n", results[i].event_number,
               results[i].event_description);
        printf("    Decision : %s\n",
               results[i].decision_description);

        if (results[i].gate_reassigned) {
            printf("    Action   : nouvelle porte attribuee (%s)\n",
                   results[i].gate_id);
        }

        if (results[i].bus_reserved) {
            puts("    Action   : un bus reserve.");
        }
    }

    print_separator();
}

static void *monitoring_results(void *arg)
{
    (void)arg;

    MonitoringResult results[NB_EVENTS];
    int count = 0;

    log_stage("T6 | Monitoring", "Thread demarre.");

    while (1) {
        Message incoming = queue_pop(&monitoring_queue);

        if (incoming.type == MSG_STOP) {
            break;
        }

        if (count < NB_EVENTS) {
            results[count++] = incoming.result;
        }
    }

    print_results_table(results, count);
    log_stage("T6 | Monitoring", "Rapport final genere.");
    return NULL;
}

/* ============================================================
   MAIN
   ============================================================ */

int main(void)
{
    pthread_t threads[6];

    init_system();

    char arrival_text[8];
    char departure_text[8];

    format_clock(airport.scheduled_arrival,
                 arrival_text, sizeof(arrival_text));

    format_clock(airport.next_flight_departure,
                 departure_text, sizeof(departure_text));

    puts("\n==========================================================================");
    puts("                    AI SMART AIRPORT - POSIX");
    puts("==========================================================================");
    puts("                         CONFIGURATION INITIALE");
    print_separator();

    printf("  Vol                         : %s\n", airport.flight_code);
    printf("  Arrivee prevue              : %s\n", arrival_text);
    printf("  Passagers                   : %d\n", airport.passengers);
    printf("  Passagers en correspondance : %d\n",
           airport.connecting_passengers);
    printf("  Prochain depart              : %s\n", departure_text);
    printf("  Porte initiale              : %s\n",
           airport.gates[airport.current_gate].id);
    printf("  File de securite            : %d passagers\n",
           airport.security_queue);
    printf("  Bus disponibles             : %d\n", airport.buses);

    print_separator();
    puts("                         DEMARRAGE DES 6 THREADS");
    print_separator();

    if (pthread_create(&threads[0], NULL, event_generator, NULL) != 0 ||
        pthread_create(&threads[1], NULL, event_manager, NULL) != 0 ||
        pthread_create(&threads[2], NULL, ai_predictor, NULL) != 0 ||
        pthread_create(&threads[3], NULL, intelligent_scheduler, NULL) != 0 ||
        pthread_create(&threads[4], NULL, decision_resource_manager, NULL) != 0 ||
        pthread_create(&threads[5], NULL, monitoring_results, NULL) != 0) {
        perror("pthread_create");
        return EXIT_FAILURE;
    }

    for (int i = 0; i < 6; i++) {
        pthread_join(threads[i], NULL);
    }

    pthread_mutex_lock(&airport.mutex);

    char final_gate[8];
    snprintf(final_gate, sizeof(final_gate), "%s",
             airport.gates[airport.current_gate].id);
    int final_buses = airport.buses;

    pthread_mutex_unlock(&airport.mutex);

    puts("\n");
    print_separator();
    puts("                         ETAT FINAL DE L'AEROPORT");
    print_separator();
    printf("  Vol traite       : %s\n", airport.flight_code);
    printf("  Porte affectee   : %s\n", final_gate);
    printf("  Bus restants     : %d / %d\n", final_buses, INITIAL_BUSES);
    printf("  Duree execution  : %.3f ms\n",
           current_time_ms() - simulation_start);
    print_separator();
    puts("                    SIMULATION TERMINEE AVEC SUCCES");
    print_separator();

    pthread_mutex_destroy(&airport.mutex);
    pthread_mutex_destroy(&print_mutex);

    MessageQueue *queues[] = {
        &event_queue, &context_queue, &prediction_queue,
        &decision_queue, &monitoring_queue
    };

    for (size_t i = 0; i < sizeof(queues) / sizeof(queues[0]); i++) {
        pthread_mutex_destroy(&queues[i]->mutex);
        sem_destroy(&queues[i]->items);
    }

    sem_destroy(&buses_available);

    return EXIT_SUCCESS;
}