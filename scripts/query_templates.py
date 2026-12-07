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

"""SQL templates from the experiment description (8.1-8.7) and their instance assembler.

Every template is a function from selected sources to (SQL, sink schema). `assemble()` implements the interface the
user asked for: template name + instance count I in, a list of concrete queries out. The variable-picking part is
here (random charger or charger pair, seeded); the string substitution is the template body.

The SQL shapes were validated against `nes-repl-embedded`:
  * window units must be MINUTES/HOURS/DAYS (not MIN);
  * GROUP BY needs a window;
  * the comparison template must JOIN the two aggregated windows and use HAVING (WHERE after JOIN does not parse,
    and arithmetic in the JOIN condition does not parse);
  * the window `start` column is NOT NULL, so the sink declares `UINT64 NOT NULL`.
"""

from __future__ import annotations

import argparse
import itertools
import json
import random
from dataclasses import dataclass
from pathlib import Path

import yaml

EXP_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_QUERIES = EXP_ROOT / "experiment" / "queries.yaml"

# Series source schema produced by the loader/replay container.
SESSION_SCHEMA: tuple[tuple[str, str], ...] = (
    ("ts", "UINT64"),
    ("charger_id", "VARSIZED"),
    ("session_id", "VARSIZED"),
    ("total_kwh", "FLOAT64"),
    ("start_ms", "UINT64"),
    ("end_ms", "UINT64"),
)

TARIFF_SCHEMA: tuple[tuple[str, str], ...] = (
    ("ts", "UINT64"),
    ("charger_id", "VARSIZED"),
    ("price_per_kwh", "FLOAT64"),
)

SERIES_SCHEMA: tuple[tuple[str, str], ...] = (
    ("ts", "UINT64"),
    ("charger_id", "VARSIZED"),
    ("session_id", "VARSIZED"),
    ("current_a", "FLOAT64"),
    ("pilot_a", "FLOAT64"),
    ("current_ma", "FLOAT64"),
    ("pilot_ma", "FLOAT64"),
    ("voltage_v", "FLOAT64"),
    ("energy_kwh", "FLOAT64"),
    ("power_kw", "FLOAT64"),
)


@dataclass(frozen=True)
class AssembledQuery:
    template: str
    instance: int
    sources: tuple[str, ...]
    sql: str
    sink_schema: tuple[tuple[str, str], ...]
    sink_topic: str
    source_names: tuple[str, ...] = ()
    source_kinds: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "template": self.template,
            "instance": self.instance,
            "sources": list(self.sources),
            "source_names": list(self.source_names),
            "source_kinds": list(self.source_kinds),
            "sql": self.sql.strip(),
            "sink_schema": [{"name": name, "type": type_name} for name, type_name in self.sink_schema],
            "sink_topic": self.sink_topic,
        }


def _source(charger: str) -> str:
    return f"series_{charger}"


def agg_current(window_minutes: int):
    def build(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
        return (
            f"SELECT SUM(current_a) AS sum_current_a FROM {source} "
            f"WINDOW TUMBLING(ts, SIZE {window_minutes} MINUTES) INTO {{sink}};",
            (("sum_current_a", "FLOAT64"),),
        )

    return build


def session_total(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        f"SELECT session_id, MAX(energy_kwh) AS total_energy FROM {source} "
        "WHERE charger_id = '{charger}' GROUP BY session_id "
        "WINDOW TUMBLING(ts, SIZE 15 DAYS) INTO {sink};",
        (("session_id", "VARSIZED"), ("total_energy", "FLOAT64")),
    )


def compare_20m(source_a: str, source_b: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        "SELECT start_a, suma, sumb FROM "
        f"(SELECT start AS start_a, SUM(current_a) AS suma FROM {source_a} "
        "WINDOW TUMBLING(ts, SIZE 20 MINUTES)) "
        "INNER JOIN "
        f"(SELECT start AS start_b, SUM(current_a) AS sumb FROM {source_b} "
        "WINDOW TUMBLING(ts, SIZE 20 MINUTES)) "
        "ON start_a = start_b "
        "WINDOW TUMBLING(start_a, start_b, SIZE 20 MINUTES) "
        "HAVING suma > sumb + 200 INTO {sink};",
        (("start_a", "UINT64 NOT NULL"), ("suma", "FLOAT64"), ("sumb", "FLOAT64")),
    )


def normalize_ma(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        f"SELECT pilot_ma / 1000.0 AS pilot_a FROM {source} INTO {{sink}};",
        (("pilot_a", "FLOAT64"),),
    )


def filter_low_current(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    columns = ", ".join(name for name, _ in SERIES_SCHEMA)
    return (
        f"SELECT {columns} FROM {source} WHERE current_ma < 100 INTO {{sink}};",
        SERIES_SCHEMA,
    )


def session_reconcile(series: str, session: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        "SELECT series_session, max_energy, total_kwh, max_energy - total_kwh AS energy_delta FROM "
        f"(SELECT session_id AS series_session, MAX(energy_kwh) AS max_energy, start AS series_start FROM {series} "
        "WINDOW TUMBLING(ts, SIZE 1 DAYS) GROUP BY session_id) "
        "INNER JOIN "
        f"(SELECT session_id AS session_session, MAX(total_kwh) AS total_kwh, start AS session_start FROM {session} "
        "WINDOW TUMBLING(ts, SIZE 1 DAYS) GROUP BY session_id) "
        "ON series_session = session_session "
        "WINDOW TUMBLING(series_start, session_start, SIZE 1 DAYS) "
        "HAVING max_energy - total_kwh > 0.05 * total_kwh OR total_kwh - max_energy > 0.05 * total_kwh INTO {sink};",
        (("series_session", "VARSIZED"), ("max_energy", "FLOAT64"), ("total_kwh", "FLOAT64"), ("energy_delta", "FLOAT64")),
    )


def pilot_compliance(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        f"SELECT start, AVG(current_a) AS actual, AVG(pilot_a) AS requested, "
        f"AVG(current_a) / AVG(pilot_a) AS ratio FROM {source} "
        "WINDOW SLIDING(ts, SIZE 10 MINUTES, ADVANCE BY 1 MINUTES) "
        "HAVING ratio < 0.8 INTO {sink};",
        (("start", "UINT64 NOT NULL"), ("actual", "FLOAT64"), ("requested", "FLOAT64"), ("ratio", "FLOAT64")),
    )


def peak_coincidence(source_a: str, source_b: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        "SELECT start_a, demand_a, demand_b FROM "
        f"(SELECT start AS start_a, SUM(power_kw) AS demand_a FROM {source_a} "
        "WINDOW TUMBLING(ts, SIZE 20 MINUTES)) "
        "INNER JOIN "
        f"(SELECT start AS start_b, SUM(power_kw) AS demand_b FROM {source_b} "
        "WINDOW TUMBLING(ts, SIZE 20 MINUTES)) "
        "ON start_a = start_b "
        "WINDOW TUMBLING(start_a, start_b, SIZE 20 MINUTES) "
        "HAVING demand_a > 30 AND demand_b > 30 INTO {sink};",
        (("start_a", "UINT64 NOT NULL"), ("demand_a", "FLOAT64"), ("demand_b", "FLOAT64")),
    )


def tou_cost(series: str, tariff: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        "SELECT window_start AS start, energy_kwh, price, energy_kwh * price AS cost FROM "
        f"(SELECT start AS window_start, AVG(power_kw) * 0.25 AS energy_kwh FROM {series} "
        "WINDOW TUMBLING(ts, SIZE 15 MINUTES)) "
        "INNER JOIN "
        f"(SELECT ts AS tariff_ts, price_per_kwh AS price FROM {tariff}) "
        "ON window_start = tariff_ts "
        "WINDOW TUMBLING(window_start, tariff_ts, SIZE 15 MINUTES) INTO {sink};",
        (("start", "UINT64 NOT NULL"), ("energy_kwh", "FLOAT64"), ("price", "FLOAT64"), ("cost", "FLOAT64")),
    )


def anomaly_detect(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        f"SELECT session_id, COUNT(session_id) AS anomalies, MAX(current_a) AS max_current FROM {source} "
        "WHERE current_a > pilot_a * 1.1 OR voltage_v < 200 OR voltage_v > 240 "
        "WINDOW TUMBLING(ts, SIZE 1 HOURS) GROUP BY session_id INTO {sink};",
        (("session_id", "VARSIZED"), ("anomalies", "UINT64 NOT NULL"), ("max_current", "FLOAT64")),
    )


def utilization(source: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        f"SELECT start, COUNT(current_a) AS samples, AVG(current_a) AS avg_current, "
        f"AVG(current_a / pilot_a) AS utilization FROM {source} "
        "WINDOW TUMBLING(ts, SIZE 1 HOURS) INTO {sink};",
        (("start", "UINT64 NOT NULL"), ("samples", "UINT64 NOT NULL"), ("avg_current", "FLOAT64"), ("utilization", "FLOAT64")),
    )


TEMPLATES = {
    "agg_current_5m": ("agg", 5),
    "agg_current_10m": ("agg", 10),
    "agg_current_20m": ("agg", 20),
    "session_total": ("single", None),
    "compare_20m": ("pair", None),
    "normalize_ma": ("single", None),
    "filter_low_current": ("single", None),
    "session_reconcile": ("session_join", None),
    "pilot_compliance": ("single", None),
    "peak_coincidence": ("pair", None),
    "tou_cost": ("tariff_join", None),
    "anomaly_detect": ("single", None),
    "utilization": ("single", None),
}


def _window_template(name: str):
    kind, minutes = TEMPLATES[name]
    if kind == "agg":
        return agg_current(minutes)
    if name == "normalize_ma":
        return normalize_ma
    if name == "filter_low_current":
        return filter_low_current
    if name == "session_total":
        return session_total
    if name == "pilot_compliance":
        return pilot_compliance
    if name == "anomaly_detect":
        return anomaly_detect
    if name == "utilization":
        return utilization
    return None


def assemble(
    template: str,
    count: int,
    chargers: list[str],
    seed: int,
    instance_offset: int = 0,
    namespace: str | None = None,
) -> list[AssembledQuery]:
    """Assembles concrete queries over the given chargers (random, seeded)."""

    def source_name(kind: str, charger: str, instance: int) -> str:
        token = charger.replace("-", "_")
        return f"{kind}_{template}_{instance}_{token}" if namespace else (f"{kind}_{token}" if kind != "series" else f"series_{token}")

    if template not in TEMPLATES:
        raise ValueError(f"unknown template {template!r}; known: {sorted(TEMPLATES)}")
    if count < 1:
        raise ValueError("count must be positive")
    if not chargers:
        raise ValueError("no chargers to pick sources from")
    rng = random.Random(f"{seed}:{template}")
    kind, _ = TEMPLATES[template]
    queries: list[AssembledQuery] = []

    if kind == "pair":
        pairs = list(itertools.permutations(chargers, 2))
        if not pairs:
            raise ValueError(f"{template} needs at least two chargers")
        picks = rng.sample(pairs, count) if count <= len(pairs) else [pairs[rng.randrange(len(pairs))] for _ in range(count)]
        for offset, (a, b) in enumerate(picks):
            instance = instance_offset + offset
            names = (source_name("series", a, instance), source_name("series", b, instance))
            sql, schema = peak_coincidence(names[0], names[1]) if template == "peak_coincidence" else compare_20m(names[0], names[1])
            sql = sql.replace("{sink}", f"sink_{template}_{instance}")
            queries.append(AssembledQuery(template, instance, (a, b), sql, schema, f"{template}_{instance}", names, ("series", "series")))
        return queries

    picks = rng.sample(chargers, count) if count <= len(chargers) else [chargers[rng.randrange(len(chargers))] for _ in range(count)]
    for offset, charger in enumerate(picks):
        instance = instance_offset + offset
        sink = f"sink_{template}_{instance}"
        series = source_name("series", charger, instance)
        if template == "session_reconcile":
            session = source_name("session", charger, instance)
            sql, schema = session_reconcile(series, session)
            sql = sql.replace("{sink}", sink)
            names, kinds = (series, session), ("series", "session")
        elif template == "tou_cost":
            tariff = source_name("tariff", charger, instance)
            sql, schema = tou_cost(series, tariff)
            sql = sql.replace("{sink}", sink)
            names, kinds = (series, tariff), ("series", "tariff")
        elif template == "session_total":
            sql, schema = session_total(series)
            sql = sql.replace("{charger}", charger.replace("-", "_")).replace("{sink}", sink)
            names, kinds = (series,), ("series",)
        else:
            sql, schema = _window_template(template)(series)
            sql = sql.replace("{sink}", sink)
            names, kinds = (series,), ("series",)
        query_sources = (charger, charger) if template in {"session_reconcile", "tou_cost"} else (charger,)
        queries.append(AssembledQuery(template, instance, query_sources, sql, schema, f"{template}_{instance}", names, kinds))
    return queries


def load_groups(path: Path = DEFAULT_QUERIES) -> tuple[int, list[dict]]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return int(raw.get("seed", 1)), raw.get("groups", [])


def assemble_all(chargers: list[str], path: Path = DEFAULT_QUERIES) -> list[AssembledQuery]:
    seed, groups = load_groups(path)
    result: list[AssembledQuery] = []
    for group in groups:
        result.extend(assemble(str(group["template"]), int(group["count"]), chargers, seed))
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--queries", type=Path, default=DEFAULT_QUERIES)
    parser.add_argument("--chargers", required=True, help="comma separated charger names, e.g. charger_1,charger_2")
    args = parser.parse_args(argv)
    queries = assemble_all([name.strip() for name in args.chargers.split(",") if name.strip()], args.queries)
    print(json.dumps([query.to_dict() for query in queries], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
