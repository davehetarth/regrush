#!/usr/bin/env bash
# Load for one Experiment 1 trial. waitingroom/scripts/run_exp1.sh calls this
# through LOAD_CMD and sets RUN, RATE, DURATION and TARGET:
#
#   cd waitingroom
#   LOAD_CMD=../loadtest/exp1_load.sh scripts/run_exp1.sh
#
# run_exp1.sh already resets both services, so this doesn't. Locust's own
# stats go to loadtest/results/<run>/, not waitingroom/results/<run>/, because
# fairness.py reads every CSV in that folder.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$here/results/$RUN"

# -u RATE: each simulated user averages one arrival per second.
# --exit-code-on-error 0: failed requests are data, not a reason to stop run_exp1.sh.
"$here/.venv/bin/locust" -f "$here/locustfile.py" --headless \
  -H "$TARGET" -u "$RATE" -r "$RATE" -t "$DURATION" \
  --only-summary --exit-code-on-error 0 \
  --csv "$here/results/$RUN/locust"
