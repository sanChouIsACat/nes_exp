# nes-exps — reproducible experiment environment for the NES metrics work

This folder builds the NES binaries from the neighbouring checkout, packs them into a Docker image, brings up a
cluster with an MQTT source/sink on one Docker network, runs queries through it, checks that every metrics record kind
was produced and joined correctly, and tears everything down again.

Two modes share the same harness:

- the default **system-integrity** graph (`scripts/cluster.py`, three workers);
- the **charging-station experiment** (`experiment/*.yaml` + `--experiment`): a three-layer ACN-Data workload with
  chargers, cars, edge nodes and cloud nodes. See
  [Charging-station experiment](#charging-station-experiment-ev-charging).

It is intentionally a **system-integrity harness**, not a benchmark: the default graph, query and message rate are
small, so a failure points at the system, not at the workload.

```
nes-exps/
├── README.md                       # this file
├── .gitignore                      # generated/, artifacts/, data/, __pycache__/, .deps/, replay deps
├── docker/worker-entrypoint.sh     # starts the experiment tagger and the LogTail agent next to the worker
├── docker/experiment-tagger.py     # copies the spool into <node>/export/ adding the `experimentId` field
├── experiment/                     # charging-station inputs (orthogonal YAMLs)
│   ├── topology.yaml               #   A/B/C/D, sink cloud, ACN site/folder/window/acceleration
│   ├── specs.yaml                  #   E/F/G/H device specs, alpha, capacity mapping
│   └── queries.yaml                #   7 query templates x instance count
├── scripts/
│   ├── cluster.py                  # the default cluster graph
│   ├── cluster_model.py            # graph model + validation (DAG, unique names, reserved coordinator)
│   ├── cluster_render.py           # renders compose/topology/SLS node list from the graph
│   ├── lib.py                      # config loading, docker helpers, logging (only shared module)
│   ├── build.py                    # 1. compile + runtime image (agent baked in)
│   ├── env.py                      # 2. network, broker, workers, generated topology, tc, SLS setup
│   ├── run.py                      # 3. subscriber, query, publisher, checks, report, SLS verification
│   ├── sls.py                      # SLS logstores + machine groups/configs + "are the logs really there" check
│   ├── cleanup.py                  #   containers, compose stack, network, optional files
│   ├── start.py                    #   orchestration (build -> prepare -> env -> run) with Ctrl+C handling
│   ├── experiment_topology.py      #   flow-DAG network from topology.yaml/specs.yaml
│   ├── experiment_cluster.py       #   network + assembled queries -> NES Cluster (sources/sinks)
│   ├── experiment_definition.py    #   the 7 x 2 experiment definition
│   ├── query_templates.py          #   8.1-8.7 SQL + seeded assembler
│   └── acn_data.py                 #   ACN static snapshot -> series/session CSVs (cached)
├── docker/replay.py                # replay container (event-time acceleration, CSV over MQTT)
├── tests/test_cluster.py           # graph validation + rendering tests (unittest)
├── .deps/                          # aliyun-log-python-sdk (pip install --target), gitignored
├── generated/                      # runtime: docker-compose.yml, topology.yaml, compose.env, experiment_id
└── artifacts/                      # runtime: spool/<node>/, cli-home/, summary.json, report.json, *.log
```

## Prerequisites

- Docker with the `docker compose` plugin (v2.23+; the compose file uses inline `configs.content`).
- The development image `nebulastream/nes-development:local` (the repository's `build.sh` pulls it) — the runtime image
  is built `FROM` it, so the binaries find their libc++/vcpkg dependencies.
- `python3` on the host (standard library only; the SLS side additionally needs the Aliyun SDK, installed in
  [One-time setup](#one-time-setup)).
- Outbound access to the SLS endpoint (and to the registries used by `docker pull`/`docker build`); behind the
  mainland firewall set the proxy as shown in [One-time setup](#one-time-setup) — `build.py` forwards it to
  `docker build`.

## Running the experiment

### One-time setup

```bash
cd nes-exps

# The Aliyun SDK is only needed for the SLS side; the folder is gitignored.
pip3 install --target .deps --no-build-isolation aliyun-log-python-sdk

# Only secrets and infrastructure stay in the environment; every experiment parameter is a flag or lives in cluster.py.
export SLS_AK=...
export SLS_SK=...
# Optional, only when the build must reach the internet:
# export http_proxy=http://172.24.192.1:7890 https_proxy=$http_proxy

# First build: compile the binaries and build the runtime image (a few minutes).
python3 scripts/build.py
# one-time: the replay image (needs the runtime image)
docker build -f docker/replay.Dockerfile -t nes-exp-replay:local docker
```

`build.py` builds the checkout in `Runtime.nes_repo` (default `../nebulastream`); use `--nes-repo /path/to/nebulastream`
when the checkout lives elsewhere.

### One-shot run (recommended)

```bash
python3 scripts/start.py
```

It runs build → render → environment → query → checks → cleanup, printing every command and a PASS/FAIL table. Any
failing check makes the process exit non-zero. Useful variants:

| Command | Effect |
|---|---|
| `python3 scripts/start.py --no-build` | reuse the binaries and image (seconds instead of minutes) |
| `python3 scripts/start.py --no-build --duration 6` | short smoke run |
| `python3 scripts/start.py --no-build --keep` | leave the cluster running for manual inspection |
| `python3 scripts/start.py --experiment-id my-exp-01` | fix the experiment id (default `exp-<UTC timestamp>`) |
| `python3 scripts/start.py --rate 100 --duration 30` | higher publish rate, longer run |
| `python3 scripts/start.py --jobs 16` | more parallel compile jobs |

### Step by step

When you want to poke at the environment between stages:

```bash
python3 scripts/build.py                 # or: --skip-compile / --skip-image
python3 scripts/env.py up                # add --experiment-id <id> to fix the id
python3 scripts/env.py status
python3 scripts/run.py --duration 20     # rerun as often as you like; the spool keeps accumulating
docker exec -it nes-exp-temp-1 tc -s class show dev eth0   # per-link HTB classes
python3 scripts/cleanup.py               # --all also deletes generated/ and artifacts/
```

`env.py up` writes `generated/experiment_id`; `run.py` reads it for the SLS verification, so the id is stable across
repeated runs against the same environment.

### Results

```bash
cat artifacts/report.json      # one entry per check, SLS counts, query id
cat artifacts/summary.json     # spool aggregation
ls artifacts/*.log             # cli / publisher / subscriber / worker logs
ls artifacts/spool/<node>/     # raw JSONL; <node>/export/ is the tagged copy with experimentId
```

In SLS, each record kind has its own logstore (`nes-task`, `nes-pipeline`, `nes-placement`, `nes-payment`,
`nes-node`, `nes-loss`). Filter by the run with:

```
experimentId: "my-exp-01"
```

A successful run prints ten `PASS` lines, for example:

```
PASS  spool-task-records           714 task records
PASS  spool-node-records           4 node records (3 workers + coordinator)
PASS  temporary-worker-paid        paid workers=['temp-1:8080'] temporary=['temp-1:8080']
PASS  sls-logs-present             725 records in SLS, 721 for this query, ...
```

### Interrupt and cleanup

- **Ctrl+C** during any stage stops it, tears the environment down and exits with 130, leaving no containers or
  network behind;
- `python3 scripts/cleanup.py` removes the containers, the compose stack and the network; `--all` also deletes
  `generated/` and `artifacts/`;
- a cluster left running with `--keep` is stopped with the same `cleanup.py`.

To change the experiment itself (topology, query, resources, rate, SLS), edit `scripts/cluster.py` — see
[Changing the cluster](#changing-the-cluster) and [Parameters](#parameters). To rerun after such a change, run
`python3 scripts/cluster.py` and `python3 -m unittest discover -s tests` first, then `start.py` again.

## Charging-station experiment (EV charging)

The experiment is defined by three orthogonal YAML files and run with `--experiment`.

### Inputs

| File | Contents |
|---|---|
| `experiment/topology.yaml` | `stations` (A, specified by the experimenter), `station_selection` (`busiest`/`lexicographic`), `cars_per_station` (B), `edge_nodes` (C), `cloud_nodes` (D), `sink_cloud`, and the ACN `data` block (`site`, `folders`, `start`, `window_days`, `acceleration`) |
| `experiment/specs.yaml` | charger spec set E, car spec set F, edge spec G, cloud spec H (CPU, memory GB, up/down Mbps), `alpha`, `capacity_memory_fraction`, and the uniform operator demand `operator_demand.compute` (F_o, NES compute units) / `operator_demand.memory_bytes` (M_o, bytes; 0 = no memory constraint) |
| `experiment/queries.yaml` | query groups: template name + instance count (`count`), plus the assembler seed |

The generated network is the flow-DAG approximation of the three-layer topology:

```
charger-i        -> car-i-b
charger-i        -> edgecomputing-<min>-<max>
car-i-b          -> edgecomputing-<min>-<max>
edgecomputing-j  -> cloudcomputing-k
cloudcomputing-k -> cloudcomputing-<sink>
```

Worker names use **hyphens**, not underscores: NES rejects `car_1_1` with `invalid hostname`. A directed edge
`u -> v` gets `min(u.up_mbps, v.down_mbps)`; the same value is written to the topology and used by the `tc` shaping.

### CPU limits and proportional shares

Each worker service gets both:

- `cpus`: the absolute cgroup quota (`cpu.max`), from the device spec;
- `cpu_shares`: a proportional weight, derived automatically as `1024 * cpus` (or the explicit
  `Resources.cpu_shares`).

The shares make contention roughly proportional even when several containers run on the same host (e.g. 4:2:16
becomes 4096:2048:16384). They are only a **relative** weight: with no contention a container may still use up to its
`cpus` quota. For the absolute ratios to match the model, the host must have at least `sum(cpus)` cores; otherwise
all containers compete for fewer cores and the nominal quotas cannot be delivered.

### Four-stage pipeline

`start.py --experiment` runs:

1. **build** — compile NES and build `nes-exp-runtime:local` (the runtime image also contains iproute2, LogTail and
   the experiment tagger);
2. **prepare** — sparse-clone the ACN static snapshot, slice the configured window, bind stationIDs to chargers
   (lexicographic, cyclic reuse), reconstruct sessions, and write `series/<charger>.csv` /
   `sessions/<charger>.csv` under `data/acn/prepared/<site>-<folder>-<start>-<days>/`. The stage is cached by
   `manifest.json`, so a second run does not download or parse again;
3. **environment** — render the compose stack (`generated/`), start the broker and the A+B+C+D workers, wait for the
   workers, set up SLS and apply per-edge `tc`;
4. **run** — assemble the queries (7 templates x count), submit them all, replay the prepared data at the configured
   acceleration, stop the queries, verify the spool and SLS, and write `artifacts/report.json` and
   `artifacts/manifest.json`.

```bash
# First run (or a new window): explicitly allow the one-time fetch
python3 scripts/start.py --experiment --download --prepare-only

# Full run after the data is cached: no network access for the ACN data
python3 scripts/start.py --experiment --no-build --replay-speed 60 --replay-max-events 3600 --duration 40

# Reuse the binaries, the cached data and a local ACN folder
python3 scripts/start.py --no-build --experiment   --data-files "/path/to/ACN-Data-Static/time series data/office_01/Parking_Lot_01"   --replay-speed 60 --replay-max-events 3600 --duration 40

# Bypass prepare entirely (debugging only)
python3 scripts/start.py --no-build --experiment   --replay-data data/acn/prepared/office_01-Parking_Lot_01-20191002-1800-15d   --replay-speed 60 --replay-max-events 3600 --duration 40
```

### Data window

The static snapshot is the only ACN source with per-sample time series; the official API returns `null` time series
for 2021 sessions and no sessions after 2021-09. The default is therefore:

```yaml
data:
  site: office_01
  folders: [California_Garage_01, California_Garage_02]
  source: static
  start: "2019-10-02T18:00:00Z"
  window_days: 15
  acceleration: 60
```

`stations` (A) is part of the prepared-directory name and of the cache-shape check. Changing A re-slices and
re-binds the same ACN folder (it does **not** download another site); if A exceeds the distinct stationIDs in the
folder, IDs are reused cyclically. Changing `site`/`folder` makes the prepare stage sparse-checkout that folder
(downloading it if the clone does not have it yet).

The start time is deliberately **18:00 UTC, not midnight**: charger 1 is idle until mid-afternoon on 2019-10-02, so
a midnight start leaves the charger-2 queries without tuples for the first hours. With 18:00 both chargers emit from
the first replayed event.

### Query assembly

`query_templates.assemble(template, count, chargers, seed, namespace=...)` is the interface: template name + count I
in, concrete SQL out. Each instance gets its own logical sources and MQTT client id
(`series_<template>_<instance>_<charger>`), so several queries may subscribe to the same ACN topic without one client
kicking another off the broker. The sink topic is `<template>_<instance>`; all sinks are MQTT sinks on
`cloudcomputing-1`.

The SQL shapes are validated against `nes-repl-embedded`:

- window units are `MINUTES` / `HOURS` / `DAYS` (`MIN` is a parse error);
- `GROUP BY` requires a window;
- the comparison template must use aggregated subqueries + `INNER JOIN` on the window start + `HAVING`
  (`WHERE` after a join and arithmetic in the join condition do not parse);
- the window `start` field is non-null in the sink schema.

### Manifest

`artifacts/manifest.json` records, for every run:

- the input files (`experiment/topology.yaml`, `specs.yaml`, `queries.yaml`) by absolute path, size and `sha256`,
  plus the git commit and the generated topology hash (decision A: no duplicate copies);
- one entry per query: `queryId`, `template`, `instance`, `sources`, `sinkTopic`, the full SQL and the number of
  non-empty sink messages;
- the report additionally contains `perQuery` task / pipeline / placement / payment counts and sink messages.

### Constraints and troubleshooting

- **Hyphenated names.** NES validates worker hostnames; `car_1_1` is rejected, `car-1-1` works. Use hyphens
  everywhere a device name is a hostname.
- **Multi-hop MGPA.** Cloud sinks require the multi-hop MGPA change (NES commit `1cf29d27` "follow paper2 multi-hop
  and unit-based MGPA"). With the old placement, `charger-1 -> cloudcomputing-1` is rejected with
  `placement failure; MGPA placement violates connectivity`.
- **Replay timing.** The MQTT source subscribes a few seconds after `nes-cli start` returns. Start the replay after
  submission (as `start.py` does), and stop the replay **before** stopping the queries; a busy MQTT source can
  otherwise block graceful shutdown.
- **Data volume.** 3600 events at 60x is about 40 seconds of wall-clock; the smoke run uses this. For a longer run,
  raise `--replay-max-events` and `--duration` proportionally.

## The pipeline scripts, one job each

| Script | What it does | What it does **not** do |
|---|---|---|
| `build.py` | `cmake --build` in the dev image (configuring first if needed), stages the binaries, `docker build` the runtime image, smoke-runs `nes-cli --version` | touch containers, networks, or the spool |
| `env.py up` | renders `generated/docker-compose.yml`, `generated/topology.yaml` and `generated/compose.env`, creates the network, creates the per-kind SLS logstores and the per-node machine groups/configs, `docker compose up -d`, waits for “Server listening”, installs the per-link bandwidth shaping | submit queries or publish messages |
| `run.py` | starts the MQTT subscriber for the graph's sink topics, submits the query via `nes-cli` (its own LogTail agent), publishes at `Workload.publish_rate`, stops the query, waits for SLS to have the records, collects logs, summarizes the spool, writes `report.json` | create or destroy the environment |
| `cleanup.py` | removes publisher/subscriber/cli containers, `docker compose down -v`, deletes the network, optionally `generated/`+`artifacts/` | stop a running query (the run script does that) |
| `start.py` | sequences build → env → run → cleanup, installs SIGINT/SIGTERM handlers | implement any of the four stages itself |

## What the environment looks like

```
        MQTT input (nes/input)
                 │
        ┌────────▼─────────┐      ┌──────────────┐      ┌──────────────────┐
        │ worker-1 (STABLE)│─────▶│ temp-1 (TEMP)│─────▶│ worker-2 (STABLE)│──▶ MQTT output (nes/output)
        │ MQTT source      │      │ filter       │      │ MQTT sink        │
        │ α=1.0            │      │ α=0.1, 20mbit│      │ α=1.0            │
        └──────────────────┘      └──────────────┘      └──────────────────┘
                └──────────────────── also a direct 8080→worker-2 link ───────────────┘
```

- The default graph has two STABLE workers and one TEMPORARY worker, so MGPA has something to claim and the run
  produces `payment` records; edit `build_cluster()` to change it.
- The query is `SELECT * FROM MQTT_IN WHERE DOUBLE > 0.0 INTO MQTT_OUT`: the filter is the claimable operator.
- The broker is `eclipse-mosquitto:2` with anonymous access and no persistence.
- Every worker is an independent container: its own `cpus`/`mem_limit` and its own private spool directory
  (`artifacts/spool/<node>/` mounted at `/var/log/nes-experiments/<node>`), so no container can see another one's
  records. The coordinator writes `placement`/`payment` to `artifacts/spool/coordinator/`.
- Every worker (and the coordinator) runs its **own LogTail agent inside its container**; the agent is baked into the
  runtime image and started by `docker/worker-entrypoint.sh` next to the worker process. It tails only its own
  `<node>/export/` directory and ships to SLS. The machine group and the per-kind configs of each node are created by
  `env.py up` (`sls.py setup`).
- Bandwidth is enforced **per link**: `env.py up` resolves the worker IPs and installs one HTB class per outgoing
  edge (`tc class … htb rate 20mbit` + a `u32` filter matching the destination IP). The same `Link.bandwidth` value
  is what the topology sends to the optimizer, so the placement model and the real limit cannot drift apart. The
  workers get `NET_ADMIN` for that.

## Configuration (`scripts/cluster.py`)

There is no config file any more. `scripts/cluster.py` exposes three strongly typed functions:

| Function | Returns | Fields |
|---|---|---|
| `build_cluster()` | `Cluster` | `workers` (`Worker`: name, `resources` cgroup limits, `threads`/`memory_bytes` capacity, `node_kind`, `energy_coefficient`, attached `sources`/`sinks`, optional `shaping.delay`), `links` (`Link`: src, dst, `bandwidth`), `query`, `optimizer` |
| `coordinator()` | `Coordinator` | node id/ordinal, spool directory, drain interval, LogTail user-defined id |
| `experiment_config()` | `ExperimentConfig` | `runtime` (repo, build dir, images, APT mirror, network, broker), `sls` (enabled, endpoint, project, logstore prefix, TTL, account id, region, prefixes, SDK path), `workload` (publish rate/value, duration) |

`build_experiment()` combines them; the scripts consume it through `lib.Config`. Every run-time parameter is either a
field in this file or a command-line flag — the only environment variables the scripts read are `SLS_AK`/`SLS_SK`
(secrets) and the standard proxy variables forwarded to `docker build`. Typo a field and the scripts fail at import
time.

## Parameters

Everything is a command-line flag or a field in `cluster.py`; the only environment variables are `SLS_AK`/`SLS_SK`
(secrets, never passed as arguments) and the proxy variables that `docker build` reads.

**CLI flags**

| Script | Flags |
|---|---|
| `start.py` | `--no-build`, `--keep`, `--duration SECONDS`, `--rate MESSAGES_PER_SECOND`, `--jobs N`, `--experiment-id ID`, `--nes-repo PATH` |
| `build.py` | `--skip-compile`, `--skip-image`, `--skip-verify`, `--jobs N`, `--nes-repo PATH` |
| `env.py` | `up|status`, `--experiment-id ID` (only for `up`) |
| `run.py` | `--duration SECONDS`, `--rate MESSAGES_PER_SECOND`, `--nes-repo PATH` |
| `cleanup.py` | `--all`, `--spool-only` |
| `sls.py` | `setup|verify|clean`, `--query-id ID`, `--since EPOCH`, `--timeout SECONDS` |

`--nes-repo` overrides `Runtime.nes_repo`; `--experiment-id` overrides the generated timestamp and is written to
`generated/experiment_id`.

**Experiment definition (`cluster.py`)**

| Object | Fields |
|---|---|
| `Worker` | `name`, `resources.cpus`, `resources.mem_limit`, `node_kind`, `energy_coefficient`, `max_operators`, `threads`, `memory_bytes`, `sources`, `sinks`, `shaping.delay`, `shaping.interface` |
| `Source` / `Sink` | `name`, `type`, `schema`, `parser` (source only), `config` |
| `Link` | `src`, `dst`, `bandwidth` (tc rate string, also the optimizer's Mbps) |
| `Cluster` | `workers`, `links`, `query`, `optimizer` (`placement_strategy`, `beta`, `alpha_bar`, `bid_step`, `operator_compute_demand`, `operator_memory_demand`) |
| `Coordinator` | `node_id`, `node_ordinal`, `spool_directory`, `drain_interval_ms`, `logtail_user_defined_id` |
| `Runtime` | `nes_repo`, `build_dir`, `dev_image`, `runtime_image`, `logtail_image`, `apt_mirror`, `network`, `broker_container`, `broker_host` |
| `SLS` | `enabled`, `endpoint`, `project`, `logstore_prefix`, `ttl`, `account_id`, `region`, `group_prefix`, `config_prefix`, `sdk_path` |
| `Workload` | `publish_rate`, `publish_value`, `duration_seconds` |

## Experiment ID in SLS

Every run carries an experiment id so the records of different experiments can be told apart in the logstores:

- the scripts generate it (`--experiment-id` when given, otherwise `exp-YYYYmmdd-HHMMSS` in UTC) and store it in
  `generated/experiment_id`;
- the container entrypoint starts `experiment-tagger.py`, which copies every node's JSONL spool into
  `<node>/export/` and prepends a real `experimentId` field to each record (LogTail 1.8.7 cannot add constant
  fields itself: the SLS API drops them and only offers `__topic__` path extraction);
- the LogTail configs collect `/var/log/nes-experiments/<node>/export/*.jsonl`, so every uploaded record carries
  `experimentId` as a regular, indexed field — not the topic;
- each record kind has its **own logstore** (`nes-task`, `nes-pipeline`, `nes-placement`, `nes-payment`, `nes-node`,
  `nes-loss`) with **every field indexed** (`long`/`double` for numbers, `text` for the rest, `doc_value` on), so the
  stores are directly usable for filtering and SQL;
- `run.py` scopes its SLS verification with `experimentId: "<id>"` and puts the id in `artifacts/report.json`.

```bash
python3 scripts/start.py --no-build --experiment-id my-experiment   # or leave it to the timestamp
```

In the SLS console (or with the SDK) the experiment is then a field query away:

```
experimentId: "exp-20261125-063824"
```

The untagged spool stays available under `artifacts/spool/<node>/`, the tagged copy under
`artifacts/spool/<node>/export/` (both are mounted from the container).

## SLS layout

One logstore per record kind, each with all of its fields indexed:

| Logstore | Fields (indexed) |
|---|---|
| `nes-task` | ts, type, experimentId, nodeId, queryId, pipelineId, taskId, enqueueNs, startNs, endNs, onlineNs, execNs, tuples |
| `nes-pipeline` | ts, type, experimentId, nodeId, queryId, pipelineId, operatorCount, operatorIds, isSink, truncated |
| `nes-placement` | ts, type, experimentId, queryId, phase, durationNs, opCount, nodeCount, tempNodeCount, gridSize, reruns, feasible |
| `nes-payment` | ts, type, experimentId, queryId, worker, operatorId, money, unitReward, allocatedCompute, nodeTotal, alphaReported, paymentMs |
| `nes-node` | ts, type, experimentId, nodeId, host, temporary, computeCapacity, memoryCapacity, alpha |
| `nes-loss` | ts, type, experimentId, nodeId, dropped, overwritten |

Numbers are indexed as `long`/`double` with `doc_value`, so SQL works out of the box, e.g.:

```
* | select nodeId, avg(onlineNs) as avg_online, sum(tuples) as tuples group by nodeId
* | select phase, count(*) as c group by phase
* | select worker, sum(money) as total where operatorId != 0 group by worker
```

## What `run.py` verifies

The report contains one entry per check; a run exits non-zero if any fails:

- the sink published at least one non-empty value to the graph's sink topic (the CSV sink also emits an empty marker
  message, which is ignored);
- the spool holds `task`, `pipeline`, `placement`, `payment` and one `node` record per worker plus the coordinator;
- the `task` and `placement` records carry the same `queryId` (the join the paper’s A3 needs);
- the temporary worker is paid with `allocatedCompute > 0` (a zero-allocation payment row is only a record);
- `loss.jsonl` reports zero dropped records;
- **the logs are really in SLS**: every record kind (`task`, `pipeline`, `placement`, `payment`, `node`) is queryable
  in its own logstore, scoped by this experiment's `experimentId` field, and the run's `queryId` has records
  (counted per type, capped at 1000 per query); `loss` is reported but not required to be non-empty.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Workers exit with 139 before logging | they need a writable working directory; the generated compose sets `working_dir: /tmp` — keep it in `render_compose` |
| `permission denied` on spool files | containers run as your UID/GID; if an old run used root, `python3 scripts/cleanup.py --all` as root once |
| `docker build` cannot reach the Ubuntu mirror | set `APT_MIRROR` to a reachable mirror, or export the proxy (see above) |
| Sink counts twice as many messages as inputs | the CSV sink emits one empty marker per buffer; the check counts non-empty payloads |
| `env.py up` times out | `docker compose logs` / `docker logs nes-exp-worker-1`; usually the broker name or a stale network |
| SLS check fails but the spool is fine | look at the agent inside a worker: `docker exec nes-exp-worker-1 tail -50 /usr/local/ilogtail/ilogtail.LOG`; the fetched config is in `/usr/local/ilogtail/user_log_config.json`. A missing `ALIYUN_LOGTAIL_USER_ID` shows up as “fetch aliuid” loops |
| Agent runs but ships nothing | the config’s `logPath` must be `/var/log/nes-experiments/<node>/export` (the tagged copy the tagger writes); pointing it at the node directory or using a wildcard with `max_depth 0` matches nothing |
| Coordinator records missing in SLS | its container must run through `worker-entrypoint.sh` (run.py passes `--entrypoint`) and stay alive `LOGTAIL_FLUSH_SECONDS` after `nes-cli` exits |
| Image is ~1.5 GB | the binaries are copied as-is from the Debug build; `build.py` also builds a Debug tree, so the image is meant for local experiments |

## Changing the cluster

`scripts/cluster.py` is the single source of truth. Edit the graph, run the scripts, and the compose file, the NES
topology, the SLS machine groups/configs and the readiness checks follow:

```python
from cluster_model import Cluster, Link, Resources, Shaping, Sink, Source, Worker

def build_cluster() -> Cluster:
    worker_1 = Worker(
        name="worker-1",
        resources=Resources(cpus=4, mem_limit="4g"),   # cgroup limits for the container
        threads=4, memory_bytes=268435456,             # capacity reported to the optimizer
        sources=(Source(name="MQTT_IN"),),             # attached to this worker
    )
    temp_1 = Worker(
        name="temp-1",
        resources=Resources(cpus=2, mem_limit="2g"),
        node_kind="TEMPORARY",                         # placement attribute
        energy_coefficient=0.1,
        shaping=Shaping(delay="0ms"),                  # optional per-worker latency; rate comes from the links
    )
    worker_2 = Worker(name="worker-2", resources=Resources(cpus=4, mem_limit="4g"), sinks=(Sink(name="MQTT_OUT"),))
    return Cluster(
        workers=(worker_1, temp_1, worker_2),
        links=(Link("worker-1", "temp-1"), Link("worker-1", "worker-2"), Link("temp-1", "worker-2")),
        query="SELECT * FROM MQTT_IN WHERE DOUBLE > 0.0 INTO MQTT_OUT",
    )
```

Rules enforced when the graph is built (they fail before a container starts):

- worker names are unique and DNS-safe; `coordinator` is reserved for the CLI node;
- `node_kind` is `STABLE` or `TEMPORARY`, `energy_coefficient` is in (0, 1], `threads`/`memory_bytes` are positive;
- links reference existing workers, no self loops, and the directed graph is **acyclic** (NES rejects cycles);
- at least one source and one sink, with unique names; source/sink schemas are non-empty.

Notes:

- **CPU/MEM are two different things.** `resources` sets the container's cgroup limits; the optimizer sees
  `threads`/`memory_bytes`, which are passed as `--worker.query_engine.number_of_worker_threads` and
  `--worker.total_memory_in_bytes`. If you want placement to see heterogeneous machines, set both.
- **Bandwidth is shared.** `Link.bandwidth` (e.g. `"20mbit"`) is rendered as the integer Mbps of the topology's
  `downstream.bandwidth` **and** as the HTB class rate for that edge, so the optimizer and the kernel see the same
  number. `shaping.delay` only adds latency on top.
- The graph does not describe the broker, workload or SLS; those live in `experiment_config()`.

Check everything without Docker:

```bash
python3 scripts/cluster.py                    # print the whole experiment definition
python3 -m unittest discover -s tests -v
```

## Extending

- **Add a worker**: add a `Worker` + `Link` entries in `cluster.py`; nothing else. `env up` creates its spool
  directory, SLS group and six configs, and `run.py` publishes/subscribes to the graph's topics.
- **Add a source/sink**: attach `Source`/`Sink` objects to a worker and make the `query` reference their names.
- **Change workload**: `Workload.publish_rate`, `publish_value`, `duration_seconds` in `experiment_config()`.
- **Bandwidth**: `Link.bandwidth` (shared by the optimizer and tc); `Shaping.delay` for latency.
- **SLS**: `python3 scripts/sls.py clean` removes the machine groups/configs of the current graph.
