# Milestone 8 - image d'un noeud (A, B, C ou D selon la commande donnee par compose.yaml).
FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY src/ ./src/
COPY model/ ./model/

# memes options que le Makefile
RUN gcc -O2 -Wall -Wextra -std=gnu11 -pthread -Isrc -o milestone8 src/milestone8.c src/risk_model.c -lm

# lance sans argument : affiche l'aide ; compose.yaml fournit "node X --hosts ..."
ENTRYPOINT ["/app/milestone8"]
