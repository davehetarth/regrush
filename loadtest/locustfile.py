"""
RegRush load generator: students joining the waiting room.

Each Locust user is a stream of students arriving at random times (a Poisson
process), one per second on average, so `-u 200` means about 200 arrivals per
second. Each arrival is a new student who picks a course and calls POST /join.
A few courses are far more popular than the rest (Zipf), like real registration.

If a join doesn't get through (waiting room full, a node down, a network
error), the student tries again with the same request_id, so the waiting room
counts them once.

/join answers 202 WAITING straight away, and we don't wait for the final
result. The waiting room logs every request's outcome to results/<run>/, and
scripts/fairness.py reads it from there. Not waiting keeps the arrival rate
steady even when the system slows down.

Run (from loadtest/, with the stack up):
    .venv/bin/locust -f locustfile.py --headless -H http://localhost:8080 \
        -u 100 -r 100 -t 30s --reset-run smoke1
"""

import random
import uuid

import gevent
import requests
from locust import HttpUser, events, task


# --- options (locust --help lists them under "Custom arguments") -------------

@events.init_command_line_parser.add_listener
def add_options(parser):
    parser.add_argument("--courses", type=int, default=100,
                        help="number of courses, C000 to C<n-1> (must match the inventory)")
    parser.add_argument("--zipf", type=float, default=1.2,
                        help="how skewed course popularity is; higher = a few very hot courses")
    parser.add_argument("--max-attempts", type=int, default=5,
                        help="tries per join before the student gives up")
    parser.add_argument("--reset-run", default="",
                        help="if set, reset the waiting room and inventory before the test, "
                             "and log this run to waitingroom/results/<label>/")
    parser.add_argument("--inventory", default="http://localhost:8081",
                        help="inventory router URL, used only by --reset-run")


# --- before and after the test ------------------------------------------------

# How many students arrived, got into the queue, or gave up. Printed at the end.
counts = {"arrived": 0, "joined": 0, "gave_up": 0}


@events.test_start.add_listener
def reset_services(environment, **kwargs):
    label = environment.parsed_options.reset_run
    if not label:
        return  # run_exp1.sh resets both services itself
    host = environment.host
    inventory = environment.parsed_options.inventory
    requests.post(f"{host}/admin/reset", params={"run": label}, timeout=10).raise_for_status()
    requests.post(f"{inventory}/reset", timeout=10).raise_for_status()
    print(f"reset waiting room (run {label}) and inventory")


@events.quitting.add_listener
def print_counts(environment, **kwargs):
    print(f"students: {counts['arrived']} arrived, {counts['joined']} joined the queue, "
          f"{counts['gave_up']} gave up after {environment.parsed_options.max_attempts} tries")


# --- the student ---------------------------------------------------------------

class Student(HttpUser):

    def wait_time(self):
        # Random gaps with a mean of 1 s, so arrivals form a Poisson process.
        return random.expovariate(1.0)

    def on_start(self):
        options = self.environment.parsed_options
        self.courses = [f"C{k:03d}" for k in range(options.courses)]
        # Zipf: course k is picked in proportion to 1 / (k+1)^s, so C000 is the
        # hottest. The same formula as waitingroom/cmd/loadgen.
        self.weights = [1 / (k + 1) ** options.zipf for k in range(options.courses)]
        self.max_attempts = options.max_attempts

    @task
    def arrive(self):
        counts["arrived"] += 1
        body = {
            "request_id": str(uuid.uuid4()),  # kept for every retry of this join
            "student_id": "S" + uuid.uuid4().hex[:10],
            "course_id": random.choices(self.courses, weights=self.weights)[0],
        }

        for attempt in range(1, self.max_attempts + 1):
            name = "/join" if attempt == 1 else "/join (retry)"
            with self.client.post("/join", json=body, name=name, catch_response=True) as resp:
                # 202: in the queue. 200: an earlier try already got in (duplicate).
                if resp.status_code in (200, 202):
                    resp.success()
                    counts["joined"] += 1
                    return
                if resp.status_code == 400:
                    resp.failure("400 bad request: " + resp.text[:100])
                    return  # retrying the same body won't help
                # 503 REJECTED (queue full), 502/504 from nginx when a node is
                # down, 500, or 0 for a network error: all worth retrying.
                resp.failure(f"{resp.status_code} {resp.text[:100]}")
                retry_after = resp.headers.get("Retry-After") if resp.headers else None

            gevent.sleep(backoff(attempt, retry_after))

        counts["gave_up"] += 1


def backoff(attempt, retry_after):
    """Seconds to wait before the next try: what the server asked for, else
    exponential backoff (0.5 s, 1 s, 2 s, ... up to 4 s) with jitter."""
    if retry_after:
        return float(retry_after) + random.uniform(0, 0.5)
    return random.uniform(0, min(4.0, 0.5 * 2 ** (attempt - 1)))
