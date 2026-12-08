# Architecture bottleneck and changes

## Diagnosis (A16, count=8, acceleration=2000, oversample=1000 ms)

Per-container `docker stats` during replay:

| container | CPU |
|---|---:|
| nes-exp-mqtt (Mosquitto) | **97.76% (one core saturated)** |
| nes-exp-replay | 65.32% |
| charger-* workers | 19–32% |
| edge/cloud workers | mostly below 20% |

Host: **83.8% average / 96.8% peak**, 21.2 GiB.

The workers are not the bottleneck. The single-threaded Mosquitto broker is saturated,
and the single replay publisher is the second serial stage. This is why raising
acceleration from 1000 to 2000 only moved average CPU from 80.7% to 83.8%.

## What was changed

No kernel code, data schema or experiment parameters were changed. Harness/runtime changes:

1. **Idle filling and oversampling** (`scripts/data_process.py`)
   - default gap filling with fresh synthetic session ids and truncated donor curves;
   - `--oversample-ms` linear interpolation;
   - `--skip-processing`.
2. **Binary replay stream** (`data_process.py`, `docker/replay_core.py`)
   - processed series are `NESB1` length-prefixed binary records, not CSV;
   - replay reads them sequentially; processed series dir dropped from 4.3 to 2.3 GiB.
3. **Streaming replay** (`docker/replay.py`, `replay_core.py`)
   - `heapq.merge` over per-file generators; no full 20M-row list in memory.
4. **Sharded replay option** (`--replay-shards N`, default 1)
   - optional parallel publishers, each filtering its charger subset;
   - default remains one publisher because 4 shards caused a host memory spike in the
     A16 test.
5. **Monitoring** (`scripts/monitor.py`)
   - samples host CPU/memory and per-container `docker stats` into a CSV.
6. **Broker experiment**
   - EMQX 5.8.0 was tried as a multi-threaded broker; its A16 result was worse
     (71.9% average, 26.8 GiB) and it was reverted. Mosquitto remains the default.

## Remaining bottleneck

To get a stable ~100% average, the broker must be sharded: run several Mosquitto
instances, assign chargers/queries to brokers, run one replay publisher per broker,
and one subscriber per broker. That change was **not completed**; the best validated
configuration is still one Mosquitto with 83.8% average / 96.8% peak.

## Multi-broker attempt (not enabled)

A four-broker/four-replay version was implemented (`broker_count`, per-source/sink broker
fields, per-broker subscribers and replay shards). In the A16/count=8 test `nes-cli start`
exited with code 137 (OOM/killed) on the 30 GiB host before replay. The implementation is
kept behind `Runtime.broker_count`, but the validated default is back to **1 broker**.

Best validated result remains: 83.8% average / 96.8% peak CPU, 21.2 GiB RAM.

## Two-broker follow-up

A two-broker run (`NES_BROKER_COUNT=2`) also hit `nes-cli start` exit 137 before replay,
with about 18 GiB used. Query startup, not the broker count, exceeds the 30 GiB host at
104 concurrent queries when the broker layout changes. Paced/batched query submission is
the next step before re-testing multi-broker CPU.

Best validated: one broker, 83.8% average / 96.8% peak.

## Batched query start + two brokers

Re-added optional `--query-batch-size` (default 0). With 2 brokers, batch size 8:
batches 0..6 started, then a batch hit `nes-cli start` exit 137. Query-start memory
still accumulates across batches; the 30 GiB host cannot hold 104 concurrent queries
of this mix even when submitted in groups. The single-broker default remains the
validated configuration (83.8% avg / 96.8% peak).

## Batch size 4 + two brokers

With `NES_BROKER_COUNT=2` and batch size 4, batches 0..6 (56 queries) started, then
`nes-cli start` was killed again (exit 137). The 30 GiB host cannot accumulate the
query-start memory for 104 queries when two brokers are present, even at small batch
sizes. Multi-broker remains disabled; the single-broker result (83.8% avg / 96.8% peak)
is the best validated configuration.

## Swap + two brokers (validated result)

Added a 16 GiB swap file on the 30 GiB host to survive query startup. With
`NES_BROKER_COUNT=2` and all 104 queries:

- both brokers ran (57% and 54% CPU);
- 104 queries started and both replay shards published;
- steady CPU: **45.2% average / 91.0% peak**;
- memory: 25.0 GiB plus about 1 GiB swap.

So the two-broker layout does **not** improve the average; it only moves the
bottleneck. One broker is still the best measured configuration (83.8% avg /
96.8% peak).

## Correction: two brokers do not reduce query concurrency

The 45% average in the two-broker run is **not** caused by lower query concurrency. Both replay
shards were publishing (about 375k events each) and all 104 queries started. The difference is
host memory pressure: the two-broker run used 25.7 GiB plus ~3 GiB swap, while the single-broker
run used 21.2 GiB with no swap. With only 1 GiB available, workers stall on memory/swap, so CPU
cannot stay busy.

A fair two-broker comparison needs more RAM (or fewer/lighter queries). The multi-broker design
itself keeps the same query count and event stream; it should not lower concurrency.
