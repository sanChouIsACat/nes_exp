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

"""Checks the seven experiment query templates and the seeded assembler."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import query_templates as templates

CHARGERS = ["charger-1", "charger-2", "charger-3"]


class AssemblerTest(unittest.TestCase):
    def test_all_groups_are_assembled(self) -> None:
        queries = templates.assemble_all(CHARGERS)
        self.assertEqual(len(queries), 26)  # 13 groups x 2 instances
        self.assertEqual({query.template for query in queries}, set(templates.TEMPLATES))

    def test_instances_are_numbered_and_sink_topics_match(self) -> None:
        queries = templates.assemble("agg_current_5m", 3, CHARGERS, seed=1)
        self.assertEqual([query.instance for query in queries], [0, 1, 2])
        for query in queries:
            self.assertEqual(query.sink_topic, f"agg_current_5m_{query.instance}")
            self.assertIn(f"sink_agg_current_5m_{query.instance}", query.sql)
            self.assertIn("SIZE 5 MINUTES", query.sql)

    def test_window_sizes(self) -> None:
        for template, minutes in (("agg_current_5m", 5), ("agg_current_10m", 10), ("agg_current_20m", 20)):
            query = templates.assemble(template, 1, CHARGERS, seed=1)[0]
            self.assertIn(f"SIZE {minutes} MINUTES", query.sql)
            self.assertEqual(query.sink_schema, (("sum_current_a", "FLOAT64"),))

    def test_session_total_filters_the_charger_and_groups_by_session(self) -> None:
        query = templates.assemble("session_total", 1, CHARGERS, seed=1)[0]
        self.assertIn("MAX(energy_kwh)", query.sql)
        self.assertIn("GROUP BY session_id", query.sql)
        self.assertIn(f"charger_id = '{query.sources[0].replace('-', '_')}'", query.sql)
        self.assertIn("SIZE 15 DAYS", query.sql)

    def test_comparison_uses_two_different_chargers_and_having(self) -> None:
        queries = templates.assemble("compare_20m", 3, CHARGERS, seed=1)
        for query in queries:
            self.assertNotEqual(query.sources[0], query.sources[1])
            self.assertIn("INNER JOIN", query.sql)
            self.assertIn("HAVING suma > sumb + 200", query.sql)
            self.assertEqual(query.sink_schema[0], ("start_a", "UINT64 NOT NULL"))

    def test_normalisation_and_filter(self) -> None:
        normalise = templates.assemble("normalize_ma", 1, CHARGERS, seed=1)[0]
        self.assertIn("pilot_ma / 1000.0 AS pilot_a", normalise.sql)
        filtered = templates.assemble("filter_low_current", 1, CHARGERS, seed=1)[0]
        self.assertIn("WHERE current_ma < 100", filtered.sql)
        self.assertEqual(filtered.sink_schema, templates.SERIES_SCHEMA)

    def test_picks_are_distinct_when_possible(self) -> None:
        queries = templates.assemble("agg_current_5m", 3, CHARGERS, seed=1)
        self.assertEqual(len({query.sources[0] for query in queries}), 3)
        pairs = templates.assemble("compare_20m", 3, CHARGERS, seed=1)
        self.assertEqual(len({query.sources for query in pairs}), 3)

    def test_assembler_is_deterministic(self) -> None:
        first = templates.assemble_all(CHARGERS)
        second = templates.assemble_all(CHARGERS)
        self.assertEqual([query.to_dict() for query in first], [query.to_dict() for query in second])

    def test_unknown_template_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            templates.assemble("nope", 1, CHARGERS, seed=1)


if __name__ == "__main__":
    unittest.main()
