CC     ?= gcc
CFLAGS ?= -O2 -Wall -Wextra -std=gnu11 -pthread
LDLIBS  = -lm

milestone3: milestone3.c risk_model.c risk_model.h
	$(CC) $(CFLAGS) -o $@ milestone3.c risk_model.c $(LDLIBS)

run: milestone3
	./milestone3 model_lr.txt

clean:
	rm -f milestone3 milestone3_jobs.csv

.PHONY: run clean
