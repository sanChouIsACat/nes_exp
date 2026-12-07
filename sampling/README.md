# (stations, acceleration) sampling on the 16C/30GiB test machine

## Machine and image

- Host: Aliyun ECS, 16 vCPU, 30 GiB RAM (`free -g`), Ubuntu 22.04.
- Docker 29.1.3 + Compose 2.40.3.
- Runtime image: a **stripped minimal image** built from the experiment binaries
  (`nes-exp-runtime:local`, 909 MB) because pulling the 8 GB development image was too slow.
  The code is the same as `nes_kernel@1cf29d2` + `nes_exp@dad4141`.
- Fixed topology: `cars_per_station=4`, `edge_nodes=ceil(stations/4)`,
  `cloud_nodes=5`, `sink_cloud=1`.
- Sampling specs (scaled down to fit 30 GiB; **not** the original 32 GiB cloud spec):
  charger 1 CPU/1 GiB, car 1 CPU/0.5 GiB, edge 2 CPU/1 GiB, cloud 4 CPU/1 GiB.
  With the original cloud spec (32 GiB each) even one cloud node would exceed the host.

## What was sampled

Anchors of the requested region, not all 10,000 grid points:

| stations | acceleration values | workers |
|---:|---|---:|
| 1 | 1, 10, 100, 1000 | 13 |
| 2 | 1, 10, 100, 1000 | 18 |
| 4 | 1, 10, 100, 1000 | 28 |
| 6 | 1, 10, 100, 1000 | 39 |
| 8 | 1, 10, 100, 1000 | 49 |
| 16 | 100, 1000 | 91 |

`workers = 5*stations + ceil(stations/4) + 5 + 2` (chargers + cars + edges + clouds + coordinator + MQTT).

Each run used `--duration 10` and the full prepared 15-day ACN slice; the sampler read
`/proc/stat` and `/proc/meminfo` every 0.5 s. Per-run wall clock includes container startup,
TCP/MQTT setup and cleanup, so the averages are lower than a steady-state CPU load.

## Results (host averages)

| stations | workers | CPU avg % | CPU peak % | RAM avg GiB | RAM peak GiB |
|---:|---:|---:|---:|---:|---:|
| 1 | 13 | 2.11–6.04 (3.27) | 22.6–33.8 | 3.41–3.49 (3.44) | 4.4 |
| 2 | 18 | 2.57–4.64 (3.18) | 29.9–35.5 | 4.14–4.22 (4.18) | 5.2 |
| 4 | 28 | 3.43–5.78 (4.56) | 38.0–39.6 | 5.63–5.68 (5.65) | 7.2 |
| 6 | 39 | 4.18–5.64 (4.59) | 41.6–49.6 | 7.22–7.30 (7.27) | 9.6 |
| 8 | 49 | 4.79–6.00 (5.14) | 48.7–52.3 | 8.59–8.62 (8.60) | 11.6 |
| 16 | 91 | 7.93–7.99 (7.96) | 62.9–69.8 | 11.93–11.99 (11.96) | 19.7 |

The acceleration column has little effect on average CPU in these short runs: event replay is only
10 s and container startup dominates. At `acceleration=1000` the CPU average is consistently the
highest, e.g. stations=1: 6.0 % vs 2.1 % at 1x; stations=8: 6.0 % vs 4.9 %.

Raw data: `grid.csv`, `grid.json` (22 runs).

## Sizing extrapolation

A linear fit of average RAM against worker count over the measured points gives:

```
RAM_avg_GiB ≈ 0.001 + 0.131 * workers
```

| stations | workers | est. RAM avg GiB | status on 16C/30GiB |
|---:|---:|---:|---|
| 16 | 91 | 12.0 | measured, peak 19.7 GiB |
| 32 | 175 | 23.0 | likely near the 30 GiB limit at peak |
| 50 | 270 | 35.5 | does not fit 30 GiB |
| 100 | 532 | 69.9 | does not fit; 530+ containers |

CPU: peak was 70 % at stations=16; stations=32 and above are expected to saturate 16 vCPU.
These estimates use the scaled-down specs above; larger device specs increase both RAM and CPU
per worker roughly proportionally.

## Query checks

`ok=false` / `query-id-joins` for stations>=2 means one assembled query (typically the join
template) produced no task records at the short 10 s replay; the environment and the host-resource
measurements are still valid. The 10 s wall clock is intentionally short for the 3-hour budget.

## Reproduce

```bash
cd /root/nes_exp
NES_DISABLE_SLS=1 python3 scripts/sweep.py \
  --stations 1,2,4,6,8 --accelerations 1,10,100,1000 \
  --duration 10 --timeout 240 --max-seconds 4200
# stations=16 needs the extra ACN blobs once:
NES_DISABLE_SLS=1 python3 scripts/sweep.py --stations 16 --accelerations 100,1000 \
  --download-first --duration 10 --timeout 240 --max-seconds 900
```

The script restores the three experiment YAMLs in `finally` and writes
`artifacts/sampling/grid.csv|json`.
