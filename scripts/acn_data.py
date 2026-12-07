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

"""Prepares the ACN-Data replay streams from the static data snapshot.

The static snapshot (`tongxin-li/ACN-Data-Static`) stores one gzip CSV per session:

    ,Charging Current (A),Actual Pilot (A),Voltage (V),Charging State,Energy Delivered (kWh),Power (kW)
    2019-10-31T14:21:10+00:00,0.0,8.0,212.1,READY,0.0,0.0

For each station file it produces two streams:

    series/<charger>.csv   ts_ms,charger_id,session_id,current_a,pilot_a,current_ma,pilot_ma,voltage_v,energy_kwh,power_kw
    sessions/<charger>.csv ts_ms,charger_id,session_id,total_kwh,start_ms,end_ms

Stations are bound to chargers by sorted stationID with cyclic reuse (decision Q5). The download step is cached: a
completed `manifest.json` for the same site/folder/window is reused unless `--force` is given.

Note: 2024/2021 time series are not available from ACN-Data (the API returns null arrays for 2021 sessions); the
static snapshot covers 2018-2020 and is the only source with per-sample current/pilot data.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import json
import os
import re
import subprocess
from pathlib import Path

EXP_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CACHE = EXP_ROOT / "data" / "acn"
REPO_URL = "https://github.com/tongxin-li/ACN-Data-Static"
FILE_PATTERN = re.compile(r"^(?P<station>.+)-(?P<iso>\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-\d+)$")
WINDOW_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def parse_file_name(path: Path) -> tuple[str, str, dt.datetime]:
    name = path.name.removesuffix(".csv.gz")
    match = FILE_PATTERN.match(name)
    if match is None:
        raise ValueError(f"unexpected ACN file name: {path.name}")
    station = match.group("station")
    iso = match.group("iso")
    start = dt.datetime.strptime(iso, "%Y-%m-%dT%H-%M-%S-%f").replace(tzinfo=dt.timezone.utc)
    return station, name, start


def _to_ms(moment: dt.datetime) -> int:
    return int(moment.timestamp() * 1000)


def _number(raw: list[str], index: int, default: float = 0.0) -> float:
    try:
        return float(raw[index])
    except (IndexError, ValueError):
        return default


def read_session(path: Path) -> list[dict]:
    """Reads one gzip CSV; returns rows with the columns the queries need.

    Some real ACN rows have empty measurement fields, so numeric conversion is lenient; a row without a timestamp is
    skipped, and so is a row without both current and pilot values.
    """
    rows: list[dict] = []
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        reader = csv.reader(stream)
        header = next(reader, None)
        if header is None:
            return rows
        for raw in reader:
            if not raw or not raw[0].strip():
                continue
            try:
                timestamp = dt.datetime.fromisoformat(raw[0].strip().replace("Z", "+00:00"))
            except ValueError:
                continue
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=dt.timezone.utc)
            current = _number(raw, 1)
            pilot = _number(raw, 2)
            if current == 0.0 and pilot == 0.0 and all(not raw[i].strip() for i in (1, 2) if i < len(raw)):
                continue
            rows.append(
                {
                    "ts_ms": _to_ms(timestamp),
                    "current_a": current,
                    "pilot_a": pilot,
                    "voltage_v": _number(raw, 3),
                    "energy_kwh": _number(raw, 5),
                    "power_kw": _number(raw, 6),
                }
            )
    return rows


def bind_stations(station_ids: list[str], stations: int) -> dict[str, str]:
    """charger_i -> sorted stationID, reusing the list cyclically (Q5)."""
    unique = sorted(set(station_ids))
    if not unique:
        raise ValueError("no station IDs to bind")
    return {f"charger_{index}": unique[(index - 1) % len(unique)] for index in range(1, stations + 1)}


def clone_static(cache: Path, site: str, folder: str) -> Path:
    """Sparse clone of the static snapshot and checkout of one site folder (cached)."""
    repo = cache / "ACN-Data-Static"
    if not (repo / ".git").exists():
        repo.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["git", "clone", "--depth", "1", "--filter=blob:none", "--sparse", REPO_URL, str(repo)],
            check=True,
        )
    sparse_path = f"time series data/{site}/{folder}"
    inside = subprocess.run(
        ["git", "-C", str(repo), "sparse-checkout", "list"], check=False, capture_output=True, text=True
    ).stdout
    if sparse_path not in inside:
        subprocess.run(["git", "-C", str(repo), "sparse-checkout", "set", sparse_path], check=True)
    return repo / sparse_path




def _git_env(allow_download: bool) -> dict[str, str]:
    env = os.environ.copy()
    if not allow_download:
        # A partial clone otherwise lazily fetches missing blobs from the public server. Cache-only runs must never
        # touch the network; a cache miss fails with a clear message instead.
        env["GIT_NO_LAZY_FETCH"] = "1"
        env["GIT_TERMINAL_PROMPT"] = "0"
    return env


def prepared_dir_ready(out_dir: Path, stations: int) -> bool:
    """Idempotency check: every charger already has a non-empty series and sessions file."""
    series = sorted((out_dir / "series").glob("*.csv")) if (out_dir / "series").is_dir() else []
    sessions = sorted((out_dir / "sessions").glob("*.csv")) if (out_dir / "sessions").is_dir() else []
    tariffs = sorted((out_dir / "tariff").glob("*.csv")) if (out_dir / "tariff").is_dir() else []
    if len(series) < stations or len(sessions) < stations or len(tariffs) < stations:
        return False
    for path in series:
        try:
            if path.stat().st_size == 0:
                return False
            with path.open(encoding="utf-8") as stream:
                next(stream, None)  # header
                if not stream.readline():
                    return False
        except OSError:
            return False
    return True


def clone_lazy(cache: Path, site: str, allow_download: bool = False) -> Path:
    """Returns the partial clone; creates it only when `allow_download` is explicitly set."""
    repo = cache / "ACN-Data-Static"
    if not (repo / ".git").exists():
        if not allow_download:
            raise FileNotFoundError(
                f"ACN data cache not found at {repo}; run the prepare stage once with --download "
                "(or use --data-files/--replay-data) instead of hitting the public server again"
            )
        repo.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["git", "clone", "--depth", "1", "--filter=blob:none", "--no-checkout", REPO_URL, str(repo)],
            check=True,
            env=_git_env(True),
        )
    return repo


def folder_session_paths(repo: Path, site: str, folder: str, allow_download: bool = False) -> list[str]:
    result = subprocess.run(
        ["git", "-C", str(repo), "ls-tree", "-r", "--name-only", "HEAD", f"time series data/{site}/{folder}"],
        check=True,
        capture_output=True,
        text=True,
        env=_git_env(allow_download),
    )
    return [line for line in result.stdout.splitlines() if line.endswith(".csv.gz")]


def index_window(paths: list[str], start: dt.datetime, end: dt.datetime) -> dict[str, list[str]]:
    """stationID -> all session files whose start timestamp falls in [start, end)."""
    index: dict[str, list[str]] = {}
    for path in paths:
        try:
            station, _, session_start = parse_file_name(Path(path))
        except ValueError:
            continue
        if start <= session_start < end:
            index.setdefault(station, []).append(path)
    return index


def select_sessions(
    folders: list[tuple[str, dict[str, list[str]]]],
    stations: int,
    selection: str = "busiest",
) -> tuple[dict[str, str], list[tuple[str, str, list[str]]]]:
    """Fills `stations` chargers from the ordered folders.

    The first folder contributes its busiest (or lexicographic) stations; the next folder fills the remainder. When
    the folders together have fewer distinct stationIDs than A, the available stations are reused cyclically, so
    several chargers can replay the same station's data (allowed by the experiment design).
    """
    available: list[tuple[str, str, list[str]]] = []
    seen: set[str] = set()
    for folder, index in folders:
        order = sorted(index, key=(lambda station: (-len(index[station]), station)) if selection == "busiest" else (lambda station: station))
        for station in order:
            if station in seen:
                continue
            seen.add(station)
            available.append((folder, station, index[station]))
    if not available:
        raise ValueError("no stations with sessions in the configured folders/window")
    picked = [available[index % len(available)] for index in range(stations)]
    binding = {f"charger_{index}": folder_station[1] for index, folder_station in enumerate(picked, start=1)}
    return binding, picked


def materialize(repo: Path, picked: list[tuple[str, str, list[str]]], allow_download: bool = False) -> list[Path]:
    """Checks out the selected sessions; in cache-only mode a missing blob fails instead of fetching it."""
    paths = list(dict.fromkeys(path for _, _, files in picked for path in files))
    for start in range(0, len(paths), 200):
        chunk = paths[start : start + 200]
        try:
            subprocess.run(
                ["git", "-C", str(repo), "checkout", "HEAD", "--", *chunk],
                check=True,
                env=_git_env(allow_download),
            )
        except subprocess.CalledProcessError as error:
            raise FileNotFoundError(
                "the requested ACN sessions are not in the local partial clone; re-run with --download once "
                "to fetch them from the public server"
            ) from error
    return [repo / path for path in paths]

def prepare(
    files: list[Path],
    out_dir: Path,
    stations: int,
    start: dt.datetime,
    end: dt.datetime,
    site: str,
    folder: str,
    force: bool = False,
    binding: dict[str, str] | None = None,
    folders: list[str] | None = None,
    selection: list[dict] | None = None,
) -> dict:
    manifest_path = out_dir / "manifest.json"
    if manifest_path.is_file() and not force and (out_dir / "tariff").is_dir():
        cached = json.loads(manifest_path.read_text(encoding="utf-8"))
        window = cached.get("window") or {}
        same_shape = (
            int(cached.get("stations", -1)) == int(stations)
            and cached.get("site") == site
            and cached.get("folder") == folder
            and window.get("start") == start.strftime(WINDOW_FORMAT)
            and window.get("end") == end.strftime(WINDOW_FORMAT)
        )
        if same_shape:
            return cached

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "series").mkdir(exist_ok=True)
    (out_dir / "sessions").mkdir(exist_ok=True)
    (out_dir / "tariff").mkdir(exist_ok=True)

    selected_stations = set(binding.values()) if binding else None
    session_files = []
    for path in sorted(files):
        try:
            station, session_id, session_start = parse_file_name(path)
        except ValueError:
            continue
        if selected_stations is not None and station not in selected_stations:
            continue
        if session_start >= end:
            continue
        rows = read_session(path)
        rows = [row for row in rows if row["ts_ms"] >= _to_ms(start) and row["ts_ms"] < _to_ms(end)]
        if not rows:
            continue
        session_files.append((path, station, session_id, session_start, rows))

    if binding is None:
        binding = bind_stations([station for _, station, _, _, _ in session_files], stations)
    by_station: dict[str, list[tuple]] = {station: [] for station in binding.values()}
    for item in session_files:
        by_station.setdefault(item[1], []).append(item)

    counts = {}
    for charger, station in binding.items():
        series_rows = []
        session_rows = []
        for _, _, session_id, session_start, rows in sorted(by_station.get(station, []), key=lambda item: item[3]):
            # Energy Delivered is cumulative; some final rows have empty measurements, so take the maximum and fall
            # back to integrating Power over time when the column is not populated.
            total = max(row["energy_kwh"] for row in rows)
            if total <= 0.0:
                total = sum(
                    rows[index]["power_kw"] * max(0, rows[index + 1]["ts_ms"] - rows[index]["ts_ms"]) / 3_600_000.0
                    for index in range(len(rows) - 1)
                )
            start_ms = rows[0]["ts_ms"]
            end_ms = rows[-1]["ts_ms"]
            session_rows.append([start_ms, charger, session_id, total, start_ms, end_ms])
            for row in rows:
                series_rows.append(
                    [
                        row["ts_ms"],
                        charger,
                        session_id,
                        row["current_a"],
                        row["pilot_a"],
                        row["current_a"] * 1000.0,
                        row["pilot_a"] * 1000.0,
                        row["voltage_v"],
                        row["energy_kwh"],
                        row["power_kw"],
                    ]
                )
        series_rows.sort(key=lambda row: row[0])
        session_rows.sort(key=lambda row: row[4])
        with (out_dir / "series" / f"{charger}.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["ts", "charger_id", "session_id", "current_a", "pilot_a", "current_ma", "pilot_ma", "voltage_v", "energy_kwh", "power_kw"])
            writer.writerows(series_rows)
        with (out_dir / "sessions" / f"{charger}.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["ts", "charger_id", "session_id", "total_kwh", "start_ms", "end_ms"])
            writer.writerows(session_rows)
        counts[charger] = {"station": station, "sessions": len(session_rows), "seriesRows": len(series_rows)}

    # Time-of-use tariff stream: one row per 15 minutes and charger (price per kWh).
    for charger, station in binding.items():
        rows = []
        cursor = start.replace(minute=(start.minute // 15) * 15, second=0, microsecond=0)
        if cursor < start:
            cursor += dt.timedelta(minutes=15)
        while cursor < end:
            hour = cursor.hour
            if hour < 8:
                price = 0.30
            elif hour < 17:
                price = 0.60
            elif hour < 22:
                price = 1.20
            else:
                price = 0.50
            rows.append([_to_ms(cursor), charger, price])
            cursor += dt.timedelta(minutes=15)
        with (out_dir / "tariff" / f"{charger}.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["ts", "charger_id", "price_per_kwh"])
            writer.writerows(rows)

    manifest = {
        "site": site,
        "folder": folder,
        "window": {"start": start.strftime(WINDOW_FORMAT), "end": end.strftime(WINDOW_FORMAT)},
        "stations": stations,
        "binding": binding,
        "folders": folders or [folder],
        "selection": selection or [],
        "counts": counts,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    parser.add_argument("--site", default="caltech")
    parser.add_argument("--folder", default="S_Wilson_Garage_01")
    parser.add_argument("--stations", type=int, default=2)
    parser.add_argument("--start", default="2019-10-01T00:00:00Z")
    parser.add_argument("--days", type=int, default=15)
    parser.add_argument("--out", type=Path, default=DEFAULT_CACHE / "prepared")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--files", type=Path, help="use an existing folder instead of cloning")
    args = parser.parse_args(argv)

    start = dt.datetime.strptime(args.start, WINDOW_FORMAT).replace(tzinfo=dt.timezone.utc)
    end = start + dt.timedelta(days=args.days)
    source_dir = args.files or clone_static(args.cache, args.site, args.folder)
    files = sorted(source_dir.glob("*.csv.gz"))
    manifest = prepare(files, args.out, args.stations, start, end, args.site, args.folder, args.force)
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
