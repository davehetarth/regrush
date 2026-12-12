#!/usr/bin/env bash
# Experiment 1 driver: for every mode x node count x arrival rate x trial,
# scale the waiting room, reset it and the inventory, run the load, check for
# overbooking, and append fairness/throughput numbers to results/summary-exp1.csv.
#
# Needs Docker, Go and Python 3. Inventory, pick one:
#   real, in Docker:  WR_INVENTORY=http://inventory-router:8081 COMPOSE_PROFILES=inventory
#   real, on host:    (default) router on localhost:8081, see ../inventory/README.md
#   stub:             WR_INVENTORY=http://stub-inventory:8081 COMPOSE_PROFILES=stub
#
# Everything is overridable, e.g. a quick pass:
#   MODES=local NODES="1 4" RATES=100 TRIALS=1 DURATION=30s scripts/run_exp1.sh
#
# To use the team's Locust harness instead of the built-in loadgen, set LOAD_CMD;
# it runs with RUN, RATE, DURATION and TARGET in its environment, e.g.
#   LOAD_CMD='locust -f ../harness/locustfile.py --headless -H $TARGET -u $RATE -r $RATE -t $DURATION'
set -euo pipefail
cd "$(dirname "$0")/.."

MODES=${MODES:-"global local"}
NODES=${NODES:-"1 2 4"}
RATES=${RATES:-"50 100 200"}
TRIALS=${TRIALS:-3}
DURATION=${DURATION:-5m}
export WR_ADMIT_RATE=${WR_ADMIT_RATE:-50}   # per-node admission capacity (req/s)
export WR_INVENTORY=${WR_INVENTORY:-http://host.docker.internal:8081}
INVENTORY_URL=${INVENTORY_URL:-http://localhost:8081}  # same service, as seen from this machine
TARGET=${TARGET:-http://localhost:8080}
SUMMARY=${SUMMARY:-results/summary-exp1.csv}

mkdir -p results bin
[ -n "${LOAD_CMD:-}" ] || go build -o bin/loadgen ./cmd/loadgen
docker compose build -q

for mode in $MODES; do
  for n in $NODES; do
    WR_MODE=$mode docker compose up -d --scale waiting-room="$n" >/dev/null 2>&1
    sleep 6   # nodes start, nginx re-resolves the new set of containers
    for rate in $RATES; do
      for t in $(seq 1 "$TRIALS"); do
        run="exp1-$mode-n$n-r$rate-t$t"
        echo "### $run  (admit-rate ${WR_ADMIT_RATE}/s per node, $DURATION)"
        curl -fsS -XPOST "$TARGET/admin/reset?run=$run" >/dev/null
        curl -fsS -XPOST "$INVENTORY_URL/reset" >/dev/null
        sleep 1
        if [ -n "${LOAD_CMD:-}" ]; then
          RUN=$run RATE=$rate DURATION=$DURATION TARGET=$TARGET bash -c "$LOAD_CMD"
        else
          bin/loadgen -target "$TARGET" -rps "$rate" -duration "$DURATION"
        fi
        sleep 3   # let the last answers land in the logs
        curl -fsS "$INVENTORY_URL/audit" > "results/$run/audit.json"
        python3 -I -c 'import json,sys; a=json.load(open(sys.argv[1])); print("  inventory audit: ok=%s overbooked_sections=%s confirmed=%d" % (a.get("ok"), a.get("overbooked_sections"), sum(c.get("confirmed",0) for c in a.get("courses",[]))))' "results/$run/audit.json"
        python3 -I scripts/fairness.py "results/$run" --summary "$SUMMARY"
      done
    done
  done
done
echo "summary: $SUMMARY"
