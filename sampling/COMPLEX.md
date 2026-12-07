# Complex query templates and peak test

Six realistic templates were added on top of 8.1–8.7:

| ID | template | sources | shape |
|---|---|---|---|
| 8.8 | `session_reconcile` | series + session | join series `MAX(energy)` with session `total_kwh`, filter >5% difference |
| 8.9 | `pilot_compliance` | series | 10-minute sliding `AVG(current)/AVG(pilot)`, filter <0.8 |
| 8.10 | `peak_coincidence` | series ×2 | two 20-minute demand windows joined on window start |
| 8.11 | `tou_cost` | series + tariff | 15-minute energy join tariff price, compute cost |
| 8.12 | `anomaly_detect` | series | filter overcurrent/voltage, count per session |
| 8.13 | `utilization` | series | hourly sample count, average current and current/pilot |

New data/replay support:

- `acn_data.prepare` now emits `tariff/<charger>.csv` (15-minute TOU prices);
- `replay` publishes `acn/<charger>/tariff` alongside series/session;
- `experiment_cluster` builds series/session/tariff sources with separate schemas.

The six SQL shapes were validated against `nes-repl-embedded` with file sources before the
end-to-end run.

## Peak test

A=4, all 13 templates × `count=4` = **52 queries**, acceleration=1,000, reduced device specs,
steady-state sample during replay:

| config | CPU avg | CPU peak | RAM avg |
|---|---:|---:|---:|
| 48 simple queries (no compare) | 27.2% | 32.9% | 7.5 GiB |
| **52 mixed complex queries** | **32.4%** | **40.6%** | **8.1 GiB** |

So the complex mix adds ~5 percentage points of CPU and ~0.6 GiB at the same acceleration.
At acceleration=1,000 this is still far from the 16-core baseline; the main lever remains replay
rate (10,000x reached ~63% avg / 93% peak earlier) and/or even heavier joins.

The 8.5 placement error is fixed: `MGPA` now validates reachability for pinned operators, and
all 52 queries start (including the two-source joins).

## Query-count scaling (A=4, acceleration=1000)

| count per template | total queries | result |
|---:|---:|---|
| 4 | 52 | steady CPU 32.4% avg / 40.6% peak, RAM 8.1 GiB |
| 8 | 104 | failed before replay: `query start call failed` / `query status call failed`; charger-1 `Connection refused` |
| 16 | 208 | failed the same way |
| 64 | 832 | failed the same way |

So on A=4 (26 worker containers), the query manager/workers cannot start 208 or 832 concurrent
queries; the failure is query-start/status and worker unavailability, not a CPU measurement.
The practical ceiling for this topology is between 52 and 104 queries. Raising A (more workers)
or reducing per-query sources may move the ceiling, but count=64 across all 13 templates is not
runnable on the current A=4 layout.
