#!/usr/bin/env bash
# Vérifie la chaîne complète lancée par docker compose : gateway -> commandes -> Kafka -> stock.
set -euo pipefail

attendre() {
  for _ in $(seq 1 60); do
    if curl -fs "$1" > /dev/null; then return 0; fi
    sleep 2
  done
  echo "Pas de réponse : $1" >&2
  return 1
}

attendre localhost:8081/actuator/health
attendre localhost:8082/actuator/health
attendre localhost:8080/actuator/health

id=$(curl -fs -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"sku":"SKU-001","quantity":2}' | sed -E 's/.*"id":([0-9]+).*/\1/')

for _ in $(seq 1 30); do
  statut=$(curl -fs "localhost:8080/api/orders/$id" | sed -E 's/.*"status":"([A-Z]+)".*/\1/')
  if [ "$statut" = "CONFIRMED" ]; then break; fi
  sleep 1
done
echo "Commande $id : $statut"
[ "$statut" = "CONFIRMED" ]

metriques=$(curl -fs localhost:8082/actuator/prometheus)
grep -q 'application="stock-service"' <<< "$metriques"
attendre localhost:9090/-/ready
echo "OK"
