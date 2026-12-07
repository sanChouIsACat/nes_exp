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

"""Samples host CPU/memory for a (stations, acceleration) grid and writes CSV/JSON.

This is a *measurement* harness, not the final paper run: it mutates the experiment YAMLs, runs
start.py --no-build --experiment, samples /proc/stat and /proc/meminfo, and restores the YAMLs.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
TOPOLOGY = ROOT / "experiment" / "topology.yaml"
SPECS = ROOT / "experiment" / "specs.yaml"
QUERIES = ROOT / "experiment" / "queries.yaml"


def cpu_times() -> tuple[int, int]:
    fields = Path("/proc/stat").read_text().splitlines()[0].split()[1:]
    values = [int(value) for value in fields]
    idle = values[3] + values[4]
    return sum(values), idle


def mem_used_gib() -> float:
    info = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        info[key] = int(value.strip().split()[0])
    return (info["MemTotal"] - info["MemAvailable"]) / 1024 / 1024


class Sampler(threading.Thread):
    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.stop = threading.Event()
        self.cpu: list[float] = []
        self.mem: list[float] = []

    def run(self) -> None:
        last_total, last_idle = cpu_times()
        while not self.stop.is_set():
            time.sleep(0.5)
            total, idle = cpu_times()
            dt, di = total - last_total, idle - last_idle
            if dt > 0:
                self.cpu.append(100.0 * (dt - di) / dt)
            self.mem.append(mem_used_gib())
            last_total, last_idle = total, idle

    def result(self) -> dict:
        return {
            "cpuAvgPercent": round(sum(self.cpu) / len(self.cpu), 2) if self.cpu else 0.0,
            "cpuPeakPercent": round(max(self.cpu), 2) if self.cpu else 0.0,
            "memAvgGiB": round(sum(self.mem) / len(self.mem), 2) if self.mem else 0.0,
            "memPeakGiB": round(max(self.mem), 2) if self.mem else 0.0,
        }


def write_configs(stations: int, acceleration: float, query_count: int | None = None) -> None:
    topology = yaml.safe_load(TOPOLOGY.read_text(encoding="utf-8"))
    topology.update(
        stations=stations,
        cars_per_station=4,
        edge_nodes=math.ceil(stations / 4),
        cloud_nodes=5,
        sink_cloud=1,
    )
    topology.setdefault("data", {})["acceleration"] = acceleration
    TOPOLOGY.write_text(yaml.safe_dump(topology, sort_keys=False), encoding="utf-8")

    queries = yaml.safe_load(QUERIES.read_text(encoding="utf-8"))
    queries["groups"] = [group for group in queries["groups"] if stations >= 2 or group["template"] != "compare_20m"]
    if query_count:
        for group in queries["groups"]:
            group["count"] = query_count
    QUERIES.write_text(yaml.safe_dump(queries, sort_keys=False), encoding="utf-8")

    specs = {
        "charger_specs": [{"id": "e1", "cpu": 1, "memory_gb": 1, "up_mbps": 100, "down_mbps": 200}],
        "car_specs": [{"id": "f1", "cpu": 1, "memory_gb": 0.5, "up_mbps": 20, "down_mbps": 50}],
        "edge_spec": {"cpu": 2, "memory_gb": 1, "up_mbps": 1000, "down_mbps": 1000},
        "cloud_spec": {"cpu": 4, "memory_gb": 1, "up_mbps": 10000, "down_mbps": 10000},
        "alpha": {"charger": 1.0, "car": 0.1, "edge": 1.0, "cloud": 1.0},
        "capacity_memory_fraction": 0.5,
        "operator_demand": {"compute": 1, "memory_bytes": 0},
    }
    SPECS.write_text(yaml.safe_dump(specs, sort_keys=False), encoding="utf-8")


def run_cmd(args: list[str], timeout: float) -> tuple[int, float, str]:
    started = time.monotonic()
    try:
        result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
        return result.returncode, time.monotonic() - started, (result.stdout or "") + (result.stderr or "")
    except subprocess.TimeoutExpired as error:
        return 124, time.monotonic() - started, (error.stdout or "") + (error.stderr or "")


def cleanup() -> None:
    subprocess.run([sys.executable, "scripts/cleanup.py"], cwd=ROOT, capture_output=True, text=True, timeout=60)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stations", default="1,2,3,4,6,8")
    parser.add_argument("--accelerations", default="1,10,100,1000")
    parser.add_argument("--duration", type=float, default=20.0)
    parser.add_argument("--timeout", type=float, default=240.0)
    parser.add_argument("--max-seconds", type=float, default=4800.0)
    parser.add_argument("--query-count", type=int, help="override every query group's instance count")
    parser.add_argument("--replay-qos", type=int, default=1, choices=(0, 1))
    parser.add_argument("--replay-shards", type=int, default=0)
    parser.add_argument("--query-batch-size", type=int, default=0)
    parser.add_argument("--query-batch-delay", type=float, default=0.5)
    parser.add_argument("--download-first", action="store_true", help="allow the first prepare to fetch ACN data")
    parser.add_argument("--out", type=Path, default=ROOT / "artifacts" / "sampling")
    args = parser.parse_args(argv)

    station_values = [int(value) for value in args.stations.split(",") if value.strip()]
    acceleration_values = [float(value) for value in args.accelerations.split(",") if value.strip()]
    backups = {path: path.read_text(encoding="utf-8") for path in (TOPOLOGY, SPECS, QUERIES)}
    args.out.mkdir(parents=True, exist_ok=True)
    csv_path = args.out / "grid.csv"
    started_all = time.monotonic()
    rows: list[dict] = []
    first = True

    try:
        with csv_path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=[
                "stations", "acceleration", "cars", "edges", "clouds", "workers",
                "prepareSeconds", "runSeconds", "status", "exitCode", "ok",
                "cpuAvgPercent", "cpuPeakPercent", "memAvgGiB", "memPeakGiB", "detail",
            ])
            writer.writeheader()
            for stations in station_values:
                for acceleration in acceleration_values:
                    if time.monotonic() - started_all > args.max_seconds:
                        print("global deadline reached", flush=True)
                        return 0
                    write_configs(stations, acceleration, args.query_count)
                    workers = 5 * stations + math.ceil(stations / 4) + 5 + 2
                    base = {"stations": stations, "acceleration": acceleration, "cars": 4,
                            "edges": math.ceil(stations / 4), "clouds": 5, "workers": workers}

                    prepare_args = [sys.executable, "scripts/start.py", "--no-build", "--experiment", "--prepare-only"]
                    if first and args.download_first:
                        prepare_args.append("--download")
                    first = False
                    prepare_code, prepare_seconds, prepare_log = run_cmd(prepare_args, args.timeout)
                    if prepare_code != 0:
                        row = {**base, "prepareSeconds": round(prepare_seconds, 1), "runSeconds": 0,
                               "status": "prepare_failed", "exitCode": prepare_code, "ok": False,
                               "cpuAvgPercent": 0, "cpuPeakPercent": 0, "memAvgGiB": 0, "memPeakGiB": 0,
                               "detail": prepare_log.strip().splitlines()[-1][:300] if prepare_log.strip() else ""}
                        rows.append(row); writer.writerow(row); stream.flush(); continue

                    run_args = [sys.executable, "scripts/start.py", "--no-build", "--experiment",
                                "--replay-speed", str(acceleration), "--replay-max-events", "0",
                                "--duration", str(args.duration), "--replay-qos", str(args.replay_qos),
                                "--replay-shards", str(args.replay_shards),
                                "--query-batch-size", str(args.query_batch_size),
                                "--query-batch-delay", str(args.query_batch_delay)]
                    report_path = ROOT / "artifacts" / "report.json"
                    report_path.unlink(missing_ok=True)
                    sampler = Sampler(); sampler.start()
                    code, run_seconds, run_log = run_cmd(run_args, args.timeout)
                    sampler.stop.set(); sampler.join(timeout=3)
                    if code == 124:
                        cleanup()
                    metrics = sampler.result()
                    ok = False
                    detail = ""
                    if report_path.is_file():
                        try:
                            report = json.loads(report_path.read_text(encoding="utf-8"))
                            ok = bool(report.get("ok"))
                            failed = [check["name"] for check in report.get("checks", []) if not check.get("ok")]
                            detail = ",".join(failed)[:300]
                        except Exception as error:  # noqa: BLE001
                            detail = f"report parse: {error}"
                    status = "ok" if code == 0 and ok else ("timeout" if code == 124 else "failed")
                    row = {**base, "prepareSeconds": round(prepare_seconds, 1), "runSeconds": round(run_seconds, 1),
                           "status": status, "exitCode": code, "ok": ok,
                           **metrics, "detail": detail}
                    rows.append(row); writer.writerow(row); stream.flush()
                    print(json.dumps(row), flush=True)
    finally:
        for path, content in backups.items():
            path.write_text(content, encoding="utf-8")
        cleanup()
        (args.out / "grid.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
