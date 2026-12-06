# AI SMART AIRPORT - Milestone 7 : distribution et communication entre noeuds
#
#   make          compile dans build/
#   make demo     scenario TU701 sur 4 processus (A vols, B IA, C ordo, D passagers) + mesure RTT
#   make load     etude de charge N = 1 ... 1000 vols (C et D servent les messages par risque IA)
#   make run      demo + charge
#   make rt       comme "run" avec sudo (SCHED_FIFO actif) : pour les mesures finales
#   make nort     demo + charge SANS sudo (SCHED_FIFO inactif) dans results_nort/ : reference pour comparer avec Docker
#   make figs     analyse (latence par saut) + figures dans figs/ (figure 5 : natif / Docker si les CSV existent)
#   make clean    supprime build/
#
# Les CSV sont ecrits dans results/ (prefixes demo_ et load_).
# Multi-machines : voir README.md (./build/milestone7 node X --hosts ...).

CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=gnu11 -pthread
LDLIBS   = -lm
BIN      = build/milestone7
MODEL    = ../model/model_lr.txt
SUDO    ?=

$(BIN): src/milestone7.c src/risk_model.c src/risk_model.h
	@mkdir -p build
	$(CC) $(CFLAGS) -Isrc -o $@ src/milestone7.c src/risk_model.c $(LDLIBS)

demo: $(BIN)
	rm -f results/demo_*.csv
	cd results && $(SUDO) ../$(BIN) demo --model $(MODEL)
	@if [ -n "$(SUDO)" ]; then sudo chown -R $$(id -u):$$(id -g) results; fi

load: $(BIN)
	rm -f results/load_*.csv
	cd results && $(SUDO) ../$(BIN) load --model $(MODEL)
	@if [ -n "$(SUDO)" ]; then sudo chown -R $$(id -u):$$(id -g) results; fi

run: demo load

rt:
	$(MAKE) run SUDO=sudo

# meme mesure sans priorites temps reel (ne pas lancer avec sudo), dans un dossier separe
nort: $(BIN)
	mkdir -p results_nort && rm -f results_nort/*.csv
	cd results_nort && ../$(BIN) demo --model $(MODEL) --port 7720
	cd results_nort && ../$(BIN) load --model $(MODEL) --port 7720

figs:
	python3 scripts/plot_milestone7.py --csv results --out figs

clean:
	rm -rf build

.PHONY: demo load run rt nort figs clean
