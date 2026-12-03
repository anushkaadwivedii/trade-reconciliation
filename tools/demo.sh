#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f compose.yaml -f compose.platform.yaml up -d --build --wait normalizer worker monitor
mkdir -p artifacts/simulation
docker compose -f compose.yaml -f compose.platform.yaml run --rm --user "$(id -u):$(id -g)" simulator
printf 'Dashboard available at http://localhost:5080\n'
