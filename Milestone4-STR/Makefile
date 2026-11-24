CC     ?= gcc
CFLAGS ?= -O2 -Wall -Wextra -std=gnu11 -pthread
LDLIBS  = -lm
SEARCH ?= 2000          # fenêtre test->écriture simulée (us) ; make SEARCH=0 pour la course "naturelle"

all: milestone3 milestone4

milestone3: milestone3.c risk_model.c risk_model.h
	$(CC) $(CFLAGS) -o $@ milestone3.c risk_model.c $(LDLIBS)

milestone4: milestone4.c risk_model.c risk_model.h
	$(CC) $(CFLAGS) -DSEARCH_DELAY_US=$(SEARCH) -o $@ milestone4.c risk_model.c $(LDLIBS)

run: milestone4                 # scénario TU701/TU702/TU703, avec synchronisation
	./milestone4 model_lr.txt sync

nosync: milestone4              # même scénario SANS synchronisation (démonstration du conflit)
	./milestone4 model_lr.txt nosync

test: milestone4                # preuve expérimentale : 1000 essais nosync puis sync
	./milestone4 model_lr.txt test 1000

clean:
	rm -f milestone3 milestone4 milestone3_jobs.csv milestone4_jobs.csv

.PHONY: all run nosync test clean
