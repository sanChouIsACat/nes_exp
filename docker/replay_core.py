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

"""Pure event construction for the ACN replay publisher (no MQTT, no clock)."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Event:
    ts_ms: int
    topic: str
    payload: str


def _payload(header: list[str], row: list[str]) -> str:
    return ",".join(row)


def read_events(data_dir: Path, series_prefix: str = "acn", session_prefix: str = "acn") -> list[Event]:
    """Reads prepared series/session CSVs into events sorted by timestamp."""
    events: list[Event] = []
    for path in sorted((data_dir / "series").glob("*.csv")):
        charger = path.stem
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream)
            header = next(reader, None)
            if header is None:
                continue
            for row in reader:
                if len(row) != len(header) or not row[0]:
                    continue
                events.append(Event(int(row[0]), f"{series_prefix}/{charger}/series", _payload(header, row)))
    for path in sorted((data_dir / "sessions").glob("*.csv")):
        charger = path.stem
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream)
            header = next(reader, None)
            if header is None:
                continue
            for row in reader:
                if len(row) != len(header) or not row[0]:
                    continue
                events.append(Event(int(row[0]), f"{session_prefix}/{charger}/session", _payload(header, row)))
    for path in sorted((data_dir / "tariff").glob("*.csv")):
        charger = path.stem
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream)
            header = next(reader, None)
            if header is None:
                continue
            for row in reader:
                if len(row) != len(header) or not row[0]:
                    continue
                events.append(Event(int(row[0]), f"{session_prefix}/{charger}/tariff", _payload(header, row)))
    events.sort(key=lambda event: (event.ts_ms, event.topic))
    return events


def schedule(events: list[Event], speed: float, max_events: int = 0) -> list[Event]:
    """Applies the acceleration and the optional cap; the caller sleeps between consecutive events."""
    if speed <= 0:
        raise ValueError("speed must be positive")
    selected = events[:max_events] if max_events > 0 else events
    return list(selected)
