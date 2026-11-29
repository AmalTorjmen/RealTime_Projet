# AI SMART AIRPORT - Milestone 6 : ordonnancement intelligent base sur l'IA
#
#   make          compile dans build/
#   make demo     exemple de l'enonce (3 vols simultanes)
#   make load     etude de charge (N = 3 ... 48 vols)
#   make run      demo + charge
#   make rt       comme "run" avec sudo (SCHED_FIFO actif) : pour les mesures finales
#   make figs     genere les 4 figures dans figs/ a partir de results/*.csv
#   make clean    supprime build/
#
# Les CSV sont ecrits dans results/. Chaque lancement efface d'abord les anciens CSV
# qu'il va regenerer, pour ne jamais tracer des donnees perimees.
# Les figures necessitent les 3 CSV : lancer `make run` (ou `make rt`) avant `make figs`.

CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=gnu11 -pthread
LDLIBS   = -lm
BIN      = build/milestone6
MODEL    = ../model/model_lr.txt
SUDO    ?=

$(BIN): src/milestone6.c src/risk_model.c src/risk_model.h
	@mkdir -p build
	$(CC) $(CFLAGS) -Isrc -o $@ src/milestone6.c src/risk_model.c $(LDLIBS)

run:  MODE=all
run:  OLD=results/*.csv
demo: MODE=demo
demo: OLD=results/demo_*.csv
load: MODE=load
load: OLD=results/results_load.csv

run demo load: $(BIN)
	rm -f $(OLD)
	cd results && $(SUDO) ../$(BIN) $(MODE) --model $(MODEL)
	@if [ -n "$(SUDO)" ]; then sudo chown -R $$(id -u):$$(id -g) results; fi

rt:
	$(MAKE) run SUDO=sudo

figs:
	python3 scripts/plot_milestone6.py --csv results --out figs

clean:
	rm -rf build

.PHONY: run demo load rt figs clean
