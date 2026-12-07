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

"""Fills idle charger time with synthetic sessions and optionally oversamples the curves.

The raw ACN data is sparse: a charger only has rows while a car is plugged in. This stage:

1. fills every idle interval from the window start with a synthetic session, using a randomly chosen existing
   session as the shape donor (default, no flag);
2. optionally resamples each session at `oversample_ms` using linear interpolation (0 = keep the original cadence).

The processed directory mirrors `series/`, `sessions/` and `tariff/` and is cached by a manifest.
"""

from __future__ import annotations

import argparse
import bisect
import csv
import datetime as dt
import json
import random
import shutil
import struct
from pathlib import Path

EXP_ROOT = Path(__file__).resolve().parents[1]
HEADER = ["ts", "charger_id", "session_id", "current_a", "pilot_a", "current_ma", "pilot_ma", "voltage_v", "energy_kwh", "power_kw"]
NUMERIC_FIELDS = (3, 4, 5, 6, 7, 8, 9)


def _ms(iso: str) -> int:
    return int(dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def _read_series(path: Path) -> list[list]:
    rows = []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        next(reader, None)
        for row in reader:
            if len(row) != len(HEADER) or not row[0]:
                continue
            rows.append([int(row[0]), row[1], row[2]] + [float(row[i]) for i in range(3, len(HEADER))])
    return rows


def _read_sessions(path: Path) -> list[list]:
    rows = []
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        next(reader, None)
        for row in reader:
            if not row:
                continue
            rows.append([int(row[0]), row[1], row[2], float(row[3]), int(row[4]), int(row[5])])
    return rows


def _interpolate(rows: list[list], step_ms: int) -> list[list]:
    if step_ms <= 0 or len(rows) < 2:
        return rows
    result = []
    for left, right in zip(rows, rows[1:]):
        start, end = left[0], right[0]
        if end <= start:
            result.append(left)
            continue
        result.append(left)
        ts = start + step_ms
        while ts < end:
            ratio = (ts - start) / (end - start)
            out = [ts, left[1], left[2]]
            for index in NUMERIC_FIELDS:
                out.append(left[index] + (right[index] - left[index]) * ratio)
            result.append(out)
            ts += step_ms
    result.append(rows[-1])
    return result


def _fill_charger(charger: str, rows: list[list], sessions: list[list], start_ms: int, end_ms: int, rng: random.Random) -> tuple[list[list], list[list]]:
    """Fills idle intervals with synthetic sessions; returns (series rows, session rows)."""
    rows_by_session: dict[str, list[list]] = {}
    for row in rows:
        rows_by_session.setdefault(row[2], []).append(row)
    for session_rows in rows_by_session.values():
        session_rows.sort(key=lambda row: row[0])
    donors = [session_rows for session_rows in rows_by_session.values() if len(session_rows) >= 2]
    if not donors:
        return rows, sessions

    intervals = sorted(((row[4], row[5]) for row in sessions), key=lambda item: item[0])
    filled_rows = list(rows)
    filled_sessions = list(sessions)
    synthetic_index = 0

    def fill_gap(gap_start: int, gap_end: int) -> None:
        nonlocal synthetic_index
        cursor = gap_start
        while cursor < gap_end:
            donor = rng.choice(donors)
            duration = max(1, donor[-1][0] - donor[0][0])
            take_until = min(gap_end, cursor + duration)
            new_id = f"synth_{charger}_{synthetic_index}"
            synthetic_index += 1
            shifted = []
            for row in donor:
                shifted_ts = cursor + (row[0] - donor[0][0])
                if shifted_ts > take_until:
                    break
                shifted.append([shifted_ts, charger, new_id, *row[3:]])
            if not shifted:
                shifted = [[cursor, charger, new_id, *donor[0][3:]]]
            filled_rows.extend(shifted)
            total = shifted[-1][-2]  # energy_kwh is the second-to-last numeric field
            filled_sessions.append([cursor, charger, new_id, total, shifted[0][0], shifted[-1][0]])
            cursor = gap_end if take_until >= gap_end else shifted[-1][0] + 1

    cursor = start_ms
    for session_start, session_end in intervals:
        session_start = max(start_ms, session_start)
        session_end = min(end_ms, session_end)
        if session_start > cursor:
            fill_gap(cursor, session_start)
        cursor = max(cursor, session_end)
    if cursor < end_ms:
        fill_gap(cursor, end_ms)

    filled_rows.sort(key=lambda row: (row[0], row[2]))
    filled_sessions.sort(key=lambda row: row[4])
    return filled_rows, filled_sessions


def process(prepared: Path, output: Path, oversample_ms: int = 0, force: bool = False) -> dict:
    manifest_path = output / "manifest.json"
    if manifest_path.is_file() and not force:
        cached = json.loads(manifest_path.read_text(encoding="utf-8"))
        if cached.get("seriesFormat") == "binary" and len(list((output / "series").glob("*.bin"))) >= len(cached.get("counts", {})):
            for stale in (output / "series").glob("*.csv"):
                stale.unlink()
            return cached

    source_manifest = json.loads((prepared / "manifest.json").read_text(encoding="utf-8"))
    start_ms = _ms(source_manifest["window"]["start"])
    end_ms = _ms(source_manifest["window"]["end"])
    output.mkdir(parents=True, exist_ok=True)
    for name in ("series", "sessions", "tariff"):
        (output / name).mkdir(exist_ok=True)
    for name in ("sessions", "tariff"):
        for path in (prepared / name).glob("*.csv"):
            shutil.copy2(path, output / name / path.name)

    rng = random.Random(1)
    counts = {}
    for path in sorted((prepared / "series").glob("*.csv")):
        charger = path.stem
        rows = _read_series(path)
        sessions = _read_sessions(prepared / "sessions" / f"{charger}.csv")
        filled_rows, filled_sessions = _fill_charger(charger, rows, sessions, start_ms, end_ms, rng)

        by_session: dict[str, list[list]] = {}
        for row in filled_rows:
            by_session.setdefault(row[2], []).append(row)
        output_rows = []
        for session_rows in by_session.values():
            session_rows.sort(key=lambda row: row[0])
            output_rows.extend(_interpolate(session_rows, oversample_ms))
        output_rows.sort(key=lambda row: row[0])
        topic = f"acn/{charger}/series".encode()
        with (output / "series" / f"{charger}.bin").open("wb") as stream:
            stream.write(b"NESB1" + struct.pack("<H", len(topic)) + topic)
            chunk = []
            for row in output_rows:
                payload = ",".join(str(value) for value in row).encode()
                chunk.append(struct.pack("<QI", int(row[0]), len(payload)) + payload)
                if len(chunk) >= 4096:
                    stream.write(b"".join(chunk))
                    chunk.clear()
            if chunk:
                stream.write(b"".join(chunk))
        with (output / "sessions" / f"{charger}.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["ts", "charger_id", "session_id", "total_kwh", "start_ms", "end_ms"])
            writer.writerows(filled_sessions)
        counts[charger] = {"seriesRows": len(output_rows), "sessions": len(filled_sessions)}

    for stale in (output / "series").glob("*.csv"):
        stale.unlink()

    manifest = {
        "source": str(prepared),
        "oversampleMs": oversample_ms,
        "seriesFormat": "binary",
        "window": source_manifest["window"],
        "counts": counts,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--prepared", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--oversample-ms", type=int, default=0)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)
    print(json.dumps(process(args.prepared, args.out, args.oversample_ms, args.force), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
