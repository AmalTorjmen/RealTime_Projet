CC     = gcc
CFLAGS = -O2 -Wall -Wextra -pthread
all: milestone5

milestone5: milestone5.c
	$(CC) $(CFLAGS) -o $@ $< -lm

run: milestone5
	./milestone5

phase1: milestone5
	./milestone5 phase1

phase2: milestone5
	./milestone5 phase2 10 15

sweep: milestone5
	./milestone5 sweep

clean:
	rm -f milestone5

csv: milestone5
	mkdir -p csv
	./milestone5 --csv csv > run_output.txt
	./milestone5 sweep --dset nominal --csv csv > /dev/null

figs: csv
	mkdir -p figs
	python3 plot_milestone5.py --csv csv --out figs
