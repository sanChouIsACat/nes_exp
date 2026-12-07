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
import heapq
import itertools
import struct
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Event:
    ts_ms: int
    topic: str
    payload: str


def _payload(header: list[str], row: list[str]) -> str:
    return ",".join(row)


def _file_events(path: Path, topic: str):
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        header = next(reader, None)
        if header is None:
            return
        for row in reader:
            if len(row) != len(header) or not row[0]:
                continue
            yield Event(int(row[0]), topic, ",".join(row))


def _binary_events(path: Path):
    with path.open("rb") as stream:
        magic = stream.read(5)
        if magic != b"NESB1":
            raise ValueError(f"bad replay stream {path}")
        (topic_len,) = struct.unpack("<H", stream.read(2))
        topic = stream.read(topic_len).decode()
        while True:
            header = stream.read(12)
            if not header:
                return
            if len(header) != 12:
                raise ValueError(f"truncated replay stream {path}")
            ts_ms, payload_len = struct.unpack("<QI", header)
            payload = stream.read(payload_len).decode()
            yield Event(ts_ms, topic, payload)


def iter_events(data_dir: Path, series_prefix: str = "acn", session_prefix: str = "acn", chargers: set[str] | None = None):
    """Yields events from all CSV streams in timestamp order without loading them all."""
    streams = []
    def selected(path: Path) -> bool:
        return chargers is None or path.stem in chargers

    binary_series = sorted(path for path in (data_dir / "series").glob("*.bin") if selected(path))
    if binary_series:
        streams.extend(_binary_events(path) for path in binary_series)
    else:
        for path in sorted(path for path in (data_dir / "series").glob("*.csv") if selected(path)):
            streams.append(_file_events(path, f"{series_prefix}/{path.stem}/series"))
    for kind, suffix, prefix in (("sessions", "session", session_prefix), ("tariff", "tariff", session_prefix)):
        for path in sorted(path for path in (data_dir / kind).glob("*.csv") if selected(path)):
            streams.append(_file_events(path, f"{prefix}/{path.stem}/{suffix}"))
    yield from heapq.merge(*streams, key=lambda event: (event.ts_ms, event.topic))


def read_events(data_dir: Path, series_prefix: str = "acn", session_prefix: str = "acn") -> list[Event]:
    """Compatibility helper; replay uses `iter_events` to keep memory bounded."""
    return list(iter_events(data_dir, series_prefix, session_prefix))


def schedule(events, speed: float, max_events: int = 0):
    """Applies the optional cap; the caller sleeps between consecutive events."""
    if speed <= 0:
        raise ValueError("speed must be positive")
    if max_events > 0:
        return itertools.islice(events, max_events)
    return iter(events)
