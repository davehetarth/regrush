"""Drive the team's unmodified Locust student at increasing concurrency."""
import csv
import os
import time
from locust import LoadTestShape, events
from locust.runners import MasterRunner
from locustfile import Student

levels = [int(x) for x in os.environ["LEVELS"].split(",")]
seconds = int(os.environ["SECONDS_PER_LEVEL"])
prefix = "/mnt/output/" + os.environ["LABEL"]


class Sweep(LoadTestShape):
    def tick(self):
        i = int(self.get_run_time() / seconds)
        if i < len(levels):
            if getattr(self, "index", None) != i:
                self.index = i
                with open(prefix + "-clock.txt", "a") as f:
                    print(time.time(), file=f)
            return levels[i], levels[i]
        if self.get_run_time() < len(levels) * seconds + 8:
            return 0, levels[-1]


@events.test_start.add_listener
def record(environment, **kwargs):
    if isinstance(environment.runner, MasterRunner):
        return
    stream = open(f"{prefix}-{os.getpid()}.csv", "w", newline="", buffering=65536)
    writer = csv.writer(stream)
    writer.writerow(["timestamp", "request", "status", "ms", "failed"])

    @events.request.add_listener
    def sample(name, response, response_time, exception, **kwargs):
        writer.writerow([time.time(), name, getattr(response, "status_code", 0),
                         round(response_time, 3), int(exception is not None)])

    @events.test_stop.add_listener
    def finish(**kwargs):
        stream.close()
