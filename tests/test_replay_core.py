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

"""Checks the replay event construction and acceleration cap."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "docker"))

import replay_core


class ReplayCoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "series").mkdir()
        (self.root / "sessions").mkdir()
        (self.root / "series" / "charger_1.csv").write_text(
            "ts,charger_id,session_id,current_a,pilot_a,current_ma,pilot_ma,voltage_v,energy_kwh,power_kw\n"
            "1000,charger_1,s1,10.0,20.0,10000.0,20000.0,210.0,1.0,2.0\n"
            "2000,charger_1,s1,11.0,20.0,11000.0,20000.0,210.0,2.0,2.0\n",
            encoding="utf-8",
        )
        (self.root / "sessions" / "charger_1.csv").write_text(
            "ts,charger_id,session_id,total_kwh,start_ms,end_ms\n1000,charger_1,s1,2.0,1000,2000\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_events_are_sorted_and_routed(self) -> None:
        events = replay_core.read_events(self.root)
        self.assertEqual([event.ts_ms for event in events], [1000, 1000, 2000])
        topics = {event.topic for event in events}
        self.assertEqual(topics, {"acn/charger_1/series", "acn/charger_1/session"})
        series = [event for event in events if event.topic.endswith("/series")]
        self.assertTrue(series[0].payload.startswith("1000,charger_1,s1,10.0"))

    def test_schedule_caps_and_validates_speed(self) -> None:
        events = replay_core.read_events(self.root)
        self.assertEqual(len(list(replay_core.schedule(events, speed=600, max_events=2))), 2)
        with self.assertRaises(ValueError):
            replay_core.schedule(events, speed=0)


if __name__ == "__main__":
    unittest.main()
