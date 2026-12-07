# Stress findings on the 16C/30GiB test machine

## Host baseline

`stress-ng --cpu 16 --timeout 10s`: `/proc/stat` idle delta was 0, i.e. the host can reach 100%.
The sampling method is therefore not the reason for low experiment CPU.

## Replay fix

`docker/replay.py` previously waited for every QoS1 publish (`wait_for_publish`), so one
single-threaded client could not feed the workers. It now:

- sets `max_inflight_messages_set(0)`;
- never waits per message;
- supports `--qos 0` (passed from `start.py --replay-qos 0` / `sweep.py`).

Observed effect for 48 queries at `--duration 40`:

| replay | sink messages |
|---|---:|
| old QoS1 + wait | 886 |
| new QoS0, no wait | 58,796 |

Steady-state host CPU (sampled for 10–20 s while `nes-exp-replay` was running, excluding startup):

| stations | query count | acceleration | CPU avg | CPU peak | RAM avg |
|---:|---:|---:|---:|---:|---:|
| 4 | 48 (no compare) | 1,000 | 27.2% | 32.9% | 7.5 GiB |
| 16 | 96 (no compare) | 1,000 | 30.6% | 40.7% | 21.0 GiB |
| 8 | 48 (no compare) | 10,000 | 63.0% | 93.1% | 12.1 GiB |
| 8 | 48 (no compare) | 20,000 | 72.3% | 92.4% | 12.2 GiB |

So at the requested `acceleration ≤ 1000` the system does **not** reach the host baseline even
with 96 simple queries; it peaks around 41%. Pushing replay to 10,000–20,000x gets peaks near
92%, but the average is still 63–72% because replay scheduling has gaps.

## Why 56 queries looked like 12

It was **not** a hard 12-query limit.

1. The sweep read `artifacts/report.json` left by an earlier failed run (12 queries).
2. The stress `start.py` had failed during worker startup before writing a fresh report, so the
   old report was mistaken for the result.
3. With a fresh run, `generated/topology.yaml` really contains 56 queries and the CLI does start
   more than 12: a manual run printed 27 query ids and then aborted on
   `placement failure; MGPA placement violates connectivity between operator ... on charger-2
   and its consumer ... on charger-1` for the 8.5 comparison query.
4. Excluding `compare_20m`, 48 queries ran and were reported; with count=16, 96 queries ran.

Fixes applied:

- `sweep.py` deletes `artifacts/report.json` before each run and no longer trusts a stale file.
- `env.wait_until_ready` default is 180 s (larger query sets need longer worker startup).
- The remaining bug is the 8.5 join placement; it aborts the whole `nes-cli start` batch.

## Query complexity

The current 8.1–8.7 templates are mostly one aggregation/filter. Adding operator depth and joins
should raise CPU per event:

- 8.5 join (currently blocked by the placement error above);
- multi-stage `filter → window aggregation → join/aggregate → sink`;
- larger windows/state and more sinks;
- multiple sources per query.

The next stress pass should use a mix of complex queries and verify the 8.5 placement first;
otherwise more instances only add mostly idle source/sink tasks.
