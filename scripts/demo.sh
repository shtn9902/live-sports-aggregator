#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${AGGREGATOR_URL:-http://localhost:8080}"

echo "==> Waiting for aggregator health at ${BASE_URL}/health ..."
until curl -sf "${BASE_URL}/health" >/dev/null; do
  sleep 1
done

echo "==> Initial state before Provider A push events:"
curl -s "${BASE_URL}/matches/match-1001"
echo

echo "==> Running deterministic Provider A push scenario (full)..."
docker compose run --rm provider-a -scenario full

echo "==> Matches summary:"
curl -s "${BASE_URL}/matches"
echo

echo "==> Match detail (match-1001):"
curl -s "${BASE_URL}/matches/match-1001"
echo

echo "==> Current score (expected 11/1 in 1.1, sequence=4, revision=2):"
curl -s "${BASE_URL}/matches/match-1001/score"
echo

echo "==> Ordered ball-by-ball commentary (expected sequence 1, 2 [rev 2], 3, 4):"
curl -s "${BASE_URL}/matches/match-1001/commentary"
echo
