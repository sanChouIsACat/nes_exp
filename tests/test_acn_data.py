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

"""Checks the ACN static parser, station binding and window slicing on synthetic files."""

from __future__ import annotations

import csv
import datetime as dt
import gzip
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import acn_data
import data_process

HEADER = ["", "Charging Current (A)", "Actual Pilot (A)", "Voltage (V)", "Charging State", "Energy Delivered (kWh)", "Power (kW)"]


def write_session(path: Path, start: dt.datetime, minutes: int) -> None:
    rows = [HEADER]
    for index in range(minutes * 15):  # 4 s cadence
        moment = start + dt.timedelta(seconds=4 * index)
        rows.append([moment.isoformat(), str(10.0 + index * 0.1), "20.0", "210.0", "ADAPTIVE", str(index * 0.01), "1.0"])
    with gzip.open(path, "wt", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows)


class StationSelectionTest(unittest.TestCase):
    def test_busiest_first_and_fill_from_the_next_folder(self) -> None:
        first = {"s1": ["a", "b", "c"], "s2": ["d"], "s3": ["e", "f"]}
        second = {"s4": ["g", "h", "i", "j"], "s5": ["k"]}
        binding, picked = acn_data.select_sessions([("f1", first), ("f2", second)], 4, "busiest")
        self.assertEqual(binding, {"charger_1": "s1", "charger_2": "s3", "charger_3": "s2", "charger_4": "s4"})
        self.assertEqual([(folder, station) for folder, station, _ in picked], [("f1", "s1"), ("f1", "s3"), ("f1", "s2"), ("f2", "s4")])

    def test_stations_are_reused_when_A_exceeds_the_available_ids(self) -> None:
        binding, picked = acn_data.select_sessions([("f1", {"s1": ["a"], "s2": ["b"]})], 5, "busiest")
        self.assertEqual(list(binding.values()), ["s1", "s2", "s1", "s2", "s1"])
        self.assertEqual(len(picked), 5)
        self.assertEqual([station for _, station, _ in picked], ["s1", "s2", "s1", "s2", "s1"])

    def test_lexicographic_selection(self) -> None:
        binding, _ = acn_data.select_sessions([("f1", {"b": ["1"], "a": ["2", "3"]})], 2, "lexicographic")
        self.assertEqual(binding, {"charger_1": "a", "charger_2": "b"})


class DataProcessTest(unittest.TestCase):
    def test_fill_and_oversample(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = root / "raw"
            for name in ("series", "sessions", "tariff"):
                (raw / name).mkdir(parents=True)
            start = dt.datetime(2019, 10, 2, 18, 0, tzinfo=dt.timezone.utc)
            (raw / "manifest.json").write_text(
                json.dumps({"window": {"start": "2019-10-02T18:00:00Z", "end": "2019-10-02T19:00:00Z"}}),
                encoding="utf-8",
            )
            rows = [[int((start + dt.timedelta(seconds=i * 4)).timestamp() * 1000), "charger_1", "s1", 10.0, 20.0, 10000.0, 20000.0, 210.0, 0.1 * i, 2.0] for i in range(5)]
            with (raw / "series" / "charger_1.csv").open("w", newline="", encoding="utf-8") as stream:
                writer = csv.writer(stream)
                writer.writerow(["ts", "charger_id", "session_id", "current_a", "pilot_a", "current_ma", "pilot_ma", "voltage_v", "energy_kwh", "power_kw"])
                writer.writerows(rows)
            with (raw / "sessions" / "charger_1.csv").open("w", newline="", encoding="utf-8") as stream:
                writer = csv.writer(stream)
                writer.writerow(["ts", "charger_id", "session_id", "total_kwh", "start_ms", "end_ms"])
                writer.writerow([rows[0][0], "charger_1", "s1", 0.4, rows[0][0], rows[-1][0]])
            with (raw / "tariff" / "charger_1.csv").open("w", newline="", encoding="utf-8") as stream:
                writer = csv.writer(stream)
                writer.writerow(["ts", "charger_id", "price_per_kwh"])
                writer.writerow([rows[0][0], "charger_1", 0.6])
            manifest = data_process.process(raw, raw.parent / "out", oversample_ms=1000)
            self.assertGreater(manifest["counts"]["charger_1"]["sessions"], 1)
            self.assertGreater(manifest["counts"]["charger_1"]["seriesRows"], 100)


class AcnDataTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.start = dt.datetime(2019, 10, 1, tzinfo=dt.timezone.utc)
        write_session(self.root / "1-2-3-4-2019-10-01T00-00-00-000000.csv.gz", self.start, 10)
        write_session(self.root / "5-6-7-8-2019-10-01T00-00-00-000000.csv.gz", self.start + dt.timedelta(minutes=5), 10)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_parse_file_name(self) -> None:
        station, session, start = acn_data.parse_file_name(self.root / "1-2-3-4-2019-10-01T00-00-00-000000.csv.gz")
        self.assertEqual(station, "1-2-3-4")
        self.assertEqual(session, "1-2-3-4-2019-10-01T00-00-00-000000")
        self.assertEqual(start, self.start)

    def test_read_session_converts_units(self) -> None:
        rows = acn_data.read_session(self.root / "1-2-3-4-2019-10-01T00-00-00-000000.csv.gz")
        self.assertEqual(rows[0]["current_a"], 10.0)
        self.assertEqual(rows[-1]["ts_ms"] - rows[0]["ts_ms"], 4 * 1000 * (10 * 15 - 1))

    def test_binding_is_sorted_and_cyclic(self) -> None:
        binding = acn_data.bind_stations(["5-6-7-8", "1-2-3-4"], 3)
        self.assertEqual(binding, {"charger_1": "1-2-3-4", "charger_2": "5-6-7-8", "charger_3": "1-2-3-4"})

    def test_prepare_slices_and_writes_streams(self) -> None:
        out = self.root / "out"
        end = self.start + dt.timedelta(minutes=8)
        manifest = acn_data.prepare(sorted(self.root.glob("*.csv.gz")), out, 2, self.start, end, "caltech", "Folder", force=True)
        self.assertEqual(manifest["stations"], 2)
        self.assertEqual(set(manifest["binding"].values()), {"1-2-3-4", "5-6-7-8"})
        # Only the first 8 minutes are kept; each file has 4 s sampling.
        self.assertTrue((out / "series" / "charger_1.csv").is_file())
        self.assertTrue((out / "sessions" / "charger_1.csv").is_file())
        with (out / "series" / "charger_1.csv").open(encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        self.assertGreater(len(rows), 0)
        self.assertTrue(all(int(row["ts"]) < acn_data._to_ms(end) for row in rows))
        self.assertAlmostEqual(float(rows[0]["current_ma"]), float(rows[0]["current_a"]) * 1000.0)
        with (out / "sessions" / "charger_1.csv").open(encoding="utf-8") as stream:
            sessions = list(csv.DictReader(stream))
        self.assertGreaterEqual(len(sessions), 1)
        self.assertIn("total_kwh", sessions[0])

    def test_changing_the_station_count_reprepares_the_cache(self) -> None:
        write_session(self.root / "9-9-9-9-2019-10-01T00-00-00-000000.csv.gz", self.start, 10)
        out = self.root / "out"
        end = self.start + dt.timedelta(minutes=30)
        first = acn_data.prepare(sorted(self.root.glob("*.csv.gz")), out, 1, self.start, end, "caltech", "Folder", force=True)
        self.assertEqual(first["stations"], 1)
        self.assertEqual(len(first["binding"]), 1)
        second = acn_data.prepare(sorted(self.root.glob("*.csv.gz")), out, 3, self.start, end, "caltech", "Folder", force=False)
        self.assertEqual(second["stations"], 3)
        self.assertEqual(len(second["binding"]), 3)
        self.assertEqual(len(second["counts"]), 3)

    def test_prepared_dir_ready_is_idempotent(self) -> None:
        out = self.root / "prepared"
        (out / "series").mkdir(parents=True)
        (out / "sessions").mkdir()
        (out / "tariff").mkdir()
        for index in (1, 2):
            (out / "series" / f"charger_{index}.csv").write_text("ts,current_a\n1,2\n", encoding="utf-8")
            (out / "sessions" / f"charger_{index}.csv").write_text("ts,total_kwh\n1,2\n", encoding="utf-8")
            (out / "tariff" / f"charger_{index}.csv").write_text("ts,price\n1,0.5\n", encoding="utf-8")
        self.assertTrue(acn_data.prepared_dir_ready(out, 2))
        self.assertFalse(acn_data.prepared_dir_ready(out, 3))
        (out / "series" / "charger_2.csv").write_text("", encoding="utf-8")
        self.assertFalse(acn_data.prepared_dir_ready(out, 2))

    def test_clone_lazy_refuses_a_cache_miss_without_download(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                acn_data.clone_lazy(Path(tmp) / "cache", "caltech", allow_download=False)

    def test_manifest_is_reused(self) -> None:
        out = self.root / "out"
        end = self.start + dt.timedelta(minutes=30)
        first = acn_data.prepare(sorted(self.root.glob("*.csv.gz")), out, 2, self.start, end, "caltech", "Folder", force=True)
        # Remove the inputs: a cached manifest must still be returned.
        for path in self.root.glob("*.csv.gz"):
            path.unlink()
        second = acn_data.prepare([], out, 2, self.start, end, "caltech", "Folder", force=False)
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
