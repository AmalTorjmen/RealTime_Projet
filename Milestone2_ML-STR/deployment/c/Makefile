CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=gnu11
LDLIBS  = -lm

all: test_risk bench predict_case

test_risk: test_risk.c risk_model.c risk_model.h
	$(CC) $(CFLAGS) -o $@ test_risk.c risk_model.c $(LDLIBS)

bench: bench.c risk_model.c risk_model.h
	$(CC) $(CFLAGS) -o $@ bench.c risk_model.c $(LDLIBS)

predict_case: predict_case.c risk_model.c risk_model.h
	$(CC) $(CFLAGS) -o $@ predict_case.c risk_model.c $(LDLIBS)

check: test_risk
	./test_risk model_lr.txt test_vectors.csv

clean:
	rm -f test_risk bench predict_case

.PHONY: all check clean
