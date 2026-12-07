#!/usr/bin/env python3

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Samples host and per-container CPU/memory while an experiment is running.

Usage:
    python3 scripts/monitor.py --duration 60 --interval 1 --out artifacts/monitor.csv
"""

from __future__ import annotations

import argparse
import csv
import subprocess
import time
from pathlib import Path


def host_sample() -> tuple[float, float]:
    values = [int(value) for value in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
    total = sum(values)
    idle = values[3] + values[4]
    info = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        info[key] = int(value.split()[0])
    used_gib = (info["MemTotal"] - info["MemAvailable"]) / 1024 / 1024
    return (100.0 * (total - idle) / total if total else 0.0, used_gib)


def docker_sample() -> dict[str, tuple[float, float]]:
    result = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}},{{.CPUPerc}},{{.MemUsage}}"],
        capture_output=True,
        text=True,
    )
    sample = {}
    for line in result.stdout.splitlines():
        parts = line.split(",")
        if len(parts) != 3:
            continue
        name = parts[0]
        try:
            cpu = float(parts[1].strip().rstrip("%"))
            mem = float(parts[2].split("/")[0].strip().split()[0])
            if "GiB" in parts[2]:
                pass
            elif "MiB" in parts[2].split("/")[0]:
                mem /= 1024
            sample[name] = (cpu, mem)
        except ValueError:
            continue
    return sample


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--duration", type=float, default=60.0)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    containers: list[str] = []
    rows: list[list] = []
    deadline = time.monotonic() + args.duration
    previous_total = previous_idle = None
    while time.monotonic() < deadline:
        values = [int(value) for value in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
        total, idle = sum(values), values[3] + values[4]
        if previous_total is None:
            cpu = 0.0
        else:
            delta = total - previous_total
            cpu = 100.0 * (delta - (idle - previous_idle)) / delta if delta else 0.0
        previous_total, previous_idle = total, idle
        memory = (dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines()))
        used_gib = int(memory["MemTotal"].split()[0]) / 1024 / 1024 - int(memory["MemAvailable"].split()[0]) / 1024 / 1024
        sample = docker_sample()
        for name in sample:
            if name not in containers:
                containers.append(name)
        rows.append([round(time.time(), 3), round(cpu, 2), round(used_gib, 2), sample])
        time.sleep(args.interval)

    with args.out.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["timestamp", "host_cpu_percent", "host_mem_gib", *(f"{name}_cpu" for name in containers), *(f"{name}_mem_gib" for name in containers)])
        for timestamp, cpu, memory, sample in rows:
            writer.writerow([timestamp, cpu, memory, *(sample.get(name, (0.0, 0.0))[0] for name in containers), *(sample.get(name, (0.0, 0.0))[1] for name in containers)])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
