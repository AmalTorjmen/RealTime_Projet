# AI SMART AIRPORT - Milestone 8 : integration complete et scenarios de charge
#
#   make              compile dans build/
#   make demo         scenario de l'enonce : 10:05 retard TU701, 10:06 G12 indisponible, 10:07 file de 120 personnes
#   make prof RETARD=25 PORTE=G12 FILE=150     meme scenario avec les valeurs choisies par le professeur
#   make interactif   le professeur tape lui-meme les evenements (retard TU701 25 | panne G12 | file 150 | fin)
#   make normal | retard | porte | simultane | nosync | surcharge     un scenario
#   make scenarios    tous les scenarios non interactifs (normal, retard, porte, enonce, simultane, nosync, surcharge)
#   make rt           comme "scenarios" avec sudo : priorites SCHED_FIFO actives (mesures finales)
#   make figs         figures dans figs/ a partir des CSV de results/
#   make ui           interface web sur http://localhost:8080 (lancer ensuite un scenario dans un autre terminal)
#   make clean        supprime build/
#
# Les fichiers produits sont ecrits dans results/ (prefixe = nom du scenario).
# Options supplementaires : make demo ARGS="--port 7900 --speed 500"
# Multi-machines et Docker : voir README.md.

CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -std=gnu11 -pthread
LDLIBS   = -lm
BIN      = build/milestone8
MODEL    = ../model/model_lr.txt
SUDO    ?=
RETARD  ?= 25
PORTE   ?= G12
FILE    ?= 150
ARGS    ?=
RUN      = cd results && $(SUDO) ../$(BIN)
OWN      = @if [ -n "$(SUDO)" ]; then sudo chown -R $$(id -u):$$(id -g) results; fi

$(BIN): src/milestone8.c src/risk_model.c src/risk_model.h
	@mkdir -p build results
	$(CC) $(CFLAGS) -Isrc -o $@ src/milestone8.c src/risk_model.c $(LDLIBS)

demo enonce: $(BIN)
	$(RUN) enonce --model $(MODEL) $(ARGS)
	$(OWN)

prof: $(BIN)
	$(RUN) enonce --retard $(RETARD) --porte $(PORTE) --file $(FILE) --tag prof --model $(MODEL) $(ARGS)
	$(OWN)

interactif: $(BIN)
	$(RUN) interactif --model $(MODEL) $(ARGS)
	$(OWN)

normal retard porte simultane surcharge: $(BIN)
	$(RUN) $@ --model $(MODEL) $(ARGS)
	$(OWN)

nosync: $(BIN)
	$(RUN) simultane --nosync --tag simultane_nosync --model $(MODEL) $(ARGS)
	$(OWN)

scenarios: $(BIN)
	$(RUN) surcharge --model $(MODEL) > surcharge_sortie.txt
	@for s in normal retard porte enonce simultane; do \
	    echo "=== $$s"; (cd results && $(SUDO) ../$(BIN) $$s --model $(MODEL) > $${s}_sortie.txt) || exit 1; \
	done
	$(RUN) simultane --nosync --tag simultane_nosync --model $(MODEL) > simultane_nosync_sortie.txt
	$(OWN)
	@echo "Sorties completes : results/<scenario>_sortie.txt"

rt:
	$(MAKE) scenarios SUDO=sudo

figs:
	python3 scripts/plot_milestone8.py --csv results --out figs

UI_PORT ?= 8080
ui:
	python3 scripts/ui_server.py --dir results --port $(UI_PORT)

clean:
	rm -rf build

.PHONY: demo enonce prof interactif normal retard porte simultane surcharge nosync scenarios rt figs ui clean
