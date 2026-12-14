"""Publish Docker Compose CPU and working memory to the internal nginx listener."""
import json
import os
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parent


def memory_bytes(value):
    amount, unit = re.fullmatch(r"([\d.]+)\s*([KMGT]?i?B)", value.split("/")[0].strip()).groups()
    power = "BKMGT".index(unit[0])
    return round(float(amount) * (1024 if "i" in unit else 1000) ** power)


def collect():
    folder = ROOT / os.getenv("STATS_PATH", ".stats")
    folder.mkdir(parents=True, exist_ok=True)
    output = folder / "containers.prom"
    while True:
        try:
            raw = subprocess.check_output(
                ["docker", "compose", "stats", "--no-stream", "--format", "json"],
                cwd=ROOT, text=True, timeout=20)
            lines = []
            for line in raw.splitlines():
                row = json.loads(line)
                if row["Name"] in ("", "--") or row["CPUPerc"] == "--":
                    continue
                name = json.dumps(row["Name"])
                cpu = float(row["CPUPerc"].rstrip("%")) / 100
                memory = memory_bytes(row["MemUsage"])
                lines.extend([f'regrush_container_cpu_cores{{container={name}}} {cpu}',
                              f'regrush_container_memory_bytes{{container={name}}} {memory}'])
            if lines:
                lines.append(f"regrush_container_sample_seconds {time.time()}")
                tmp = output.with_suffix(".tmp")
                tmp.write_bytes(("\n".join(lines) + "\n").encode("utf8"))
                tmp.replace(output)
        except (subprocess.SubprocessError, OSError, KeyError, ValueError) as exc:
            print(f"Container sample failed: {exc}", flush=True)
        time.sleep(3)


if __name__ == "__main__":
    try:
        collect()
    except KeyboardInterrupt:
        pass
