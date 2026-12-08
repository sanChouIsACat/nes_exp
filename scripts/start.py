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

"""Orchestrates the whole experiment: build -> prepare data -> environment -> run -> cleanup.

Ctrl+C (or SIGTERM) stops the current stage, tears the environment down and exits with 130, so an interrupted run never
leaves containers, networks or the broker behind.

Usage:
    start.py --experiment     # build, download/prepare ACN data, run, clean up
    start.py --no-build       # reuse the existing binaries and image
    start.py --keep           # leave the environment running after the run
    start.py --duration 30 --rate 50
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import signal
import sys
from pathlib import Path

import acn_data
import build
import data_process
import cleanup
import env
import experiment_definition
import lib
import run as runner
import yaml
from experiment_topology import resolve_stations

SCRIPT = "start"


class Interrupted(Exception):
    """Raised from the signal handler so the cleanup in `finally` runs."""


def install_signal_handlers() -> None:
    def handler(signum, frame):  # noqa: ARG001
        raise Interrupted(f"received signal {signum}")

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)


def prepare_data(config: lib.Config, args: argparse.Namespace) -> str | None:
    """Stage 2: fetch only the window's sessions, fill A from the ordered folders, and slice them.

    `stations: auto` means up to `max_stations`; the first folder contributes its busiest stations and the remaining
    chargers come from the next folder(s). A prepared directory is reused when its manifest still matches.
    """
    if args.replay_data:
        lib.log(SCRIPT, f"using the prepared data given by --replay-data: {args.replay_data}")
        return args.replay_data
    topology_path = config.exp_root / "experiment" / "topology.yaml"
    if not topology_path.is_file():
        return None
    topology = yaml.safe_load(topology_path.read_text(encoding="utf-8"))
    data = topology.get("data") or {}
    site = str(data.get("site", "caltech"))
    folders = [str(folder) for folder in (data.get("folders") or [data.get("folder", "California_Garage_01")])]
    start = dt.datetime.strptime(str(data.get("start", "2019-10-02T18:00:00Z")), "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=dt.timezone.utc
    )
    days = int(data.get("window_days", 15))
    end = start + dt.timedelta(days=days)
    stations = resolve_stations(topology)
    selection_mode = str(topology.get("station_selection", "busiest"))
    output = (
        config.exp_root
        / "data"
        / "acn"
        / "prepared"
        / f"{site}-{'+'.join(folders)}-{start.strftime('%Y%m%d-%H%M')}-{days}d-a{stations}"
    )

    # Prepare is idempotent: if the prepared directory already contains all charger streams, we are done before
    # touching git or the network, even if the manifest was lost.
    if not args.force_download:
        if acn_data.prepared_dir_ready(output, stations):
            lib.log(SCRIPT, f"reusing prepared data at {output}")
            return str(output)
        manifest_path = output / "manifest.json"
        if manifest_path.is_file():
            cached = json.loads(manifest_path.read_text(encoding="utf-8"))
            cached_folders = cached.get("folders")
            if (
                int(cached.get("stations", -1)) == stations
                and cached.get("site") == site
                and (cached_folders is None or cached_folders == folders)
                and (cached.get("window") or {}).get("start") == start.strftime("%Y-%m-%dT%H:%M:%SZ")
                and (cached.get("window") or {}).get("end") == end.strftime("%Y-%m-%dT%H:%M:%SZ")
            ):
                lib.log(SCRIPT, f"reusing prepared manifest at {output}")
                return str(output)

    if args.data_files:
        source = Path(args.data_files)
        files = sorted(source.glob("*.csv.gz"))
        lib.log(SCRIPT, f"preparing {len(files)} files from --data-files {source} (no folder fallback)")
        manifest = acn_data.prepare(files, output, stations, start, end, site, folders[0], args.force_download)
    else:
        repo = acn_data.clone_lazy(config.exp_root / "data" / "acn", site, allow_download=args.download)
        indexed = []
        for folder in folders:
            paths = acn_data.folder_session_paths(repo, site, folder, allow_download=args.download)
            index = acn_data.index_window(paths, start, end)
            indexed.append((folder, index))
            lib.log(
                SCRIPT,
                f"{folder}: {sum(len(files) for files in index.values())} sessions across {len(index)} stations",
            )
        binding, picked = acn_data.select_sessions(indexed, stations, selection_mode)
        files = acn_data.materialize(repo, picked, allow_download=args.download)
        selection = [
            {"folder": folder, "station": station, "charger": f"charger_{index + 1}", "sessions": len(session_files)}
            for index, (folder, station, session_files) in enumerate(picked)
        ]
        shown = ", ".join(f"{entry['charger']}={entry['station']}({entry['sessions']})" for entry in selection[:8])
        lib.log(SCRIPT, f"selected {len(selection)} chargers: {shown}{' ...' if len(selection) > 8 else ''}")
        manifest = acn_data.prepare(
            files,
            output,
            stations,
            start,
            end,
            site,
            folders[0],
            args.force_download,
            binding=binding,
            folders=folders,
            selection=selection,
        )
    lib.log(
        SCRIPT,
        "prepared " + ", ".join(f"{charger}:{counts['sessions']} sessions/{counts['seriesRows']} rows" for charger, counts in manifest["counts"].items()),
    )
    return str(output)


def orchestrate(config: lib.Config, args: argparse.Namespace) -> dict:
    lib.log(SCRIPT, "stage 1/5: build")
    if args.no_build:
        build.verify_image(config)
    else:
        build.compile_binaries(config, args.jobs)
        build.build_image(config)
        build.verify_image(config)

    lib.log(SCRIPT, "stage 2/5: prepare ACN data")
    replay_data = prepare_data(config, args)
    if replay_data and not args.skip_processing:
        lib.log(SCRIPT, f"stage 3/5: process data (fill gaps, oversample {args.oversample_ms} ms)")
        processed = data_process.process(
            Path(replay_data),
            Path(f"{replay_data}-fill{'-os' + str(args.oversample_ms) if args.oversample_ms > 0 else ''}"),
            args.oversample_ms,
            args.force_download,
        )
        replay_data = str(Path(f"{replay_data}-fill{'-os' + str(args.oversample_ms) if args.oversample_ms > 0 else ''}"))
        lib.log(SCRIPT, f"processed rows: {sum(v['seriesRows'] for v in processed['counts'].values())}")

    if args.prepare_only:
        lib.log(SCRIPT, f"prepare-only: {replay_data}")
        return {"ok": True, "prepared": replay_data, "prepareOnly": True}

    lib.log(SCRIPT, "stage 4/5: environment")
    env.up(config, args.experiment_id)

    lib.log(SCRIPT, "stage 5/5: run")
    duration = args.duration if args.duration is not None else config.workload.duration_seconds
    rate = args.rate if args.rate is not None else config.workload.publish_rate
    replay_speed = args.replay_speed
    if replay_speed is None:
        topology_path = config.exp_root / "experiment" / "topology.yaml"
        topology = yaml.safe_load(topology_path.read_text(encoding="utf-8")) if topology_path.is_file() else {}
        replay_speed = float((topology.get("data") or {}).get("acceleration", 60))
    return runner.run(
        config,
        duration,
        rate,
        replay_data,
        replay_speed,
        args.replay_max_events,
        args.replay_qos,
        args.replay_shards,
        args.query_batch_size,
        args.query_batch_delay,
        args.oversample_ms,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--no-build", action="store_true", help="skip cmake and the image build")
    parser.add_argument("--keep", action="store_true", help="leave the environment running after the run")
    parser.add_argument("--duration", type=float, help="seconds to run the query")
    parser.add_argument("--rate", type=float, help="messages per second")
    parser.add_argument("--jobs", type=int, default=8, help="parallel compile jobs")
    parser.add_argument("--experiment-id", help="experiment id (default: exp-<UTC timestamp>)")
    parser.add_argument("--nes-repo", help="path to the NES checkout to build")
    parser.add_argument("--experiment", action="store_true", help="use experiment/topology.yaml")
    parser.add_argument("--replay-data", help="prepared ACN directory to replay (skips the download/prepare stage)")
    parser.add_argument("--data-files", help="existing ACN folder to parse instead of cloning the static snapshot")
    parser.add_argument(
        "--download",
        action="store_true",
        help="allow network access to fetch missing ACN sessions/folders; without it a cache miss is an error",
    )
    parser.add_argument("--prepare-only", action="store_true", help="run build + prepare + processing, then stop before the environment")
    parser.add_argument("--skip-processing", action="store_true", help="replay the raw prepared data without gap filling/oversampling")
    parser.add_argument("--oversample-ms", type=int, default=0, help="resample every session at this interval in ms (0 = original)")
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="ignore the prepared-data manifest and re-slice from the local cache (add --download to fetch misses)",
    )
    parser.add_argument("--replay-speed", type=float, help="event-time acceleration (default: data.acceleration, else 60)")
    parser.add_argument("--replay-max-events", type=int, default=0)
    parser.add_argument("--replay-qos", type=int, default=1, choices=(0, 1))
    parser.add_argument("--replay-shards", type=int, default=0)
    parser.add_argument("--query-batch-size", type=int, default=0)
    parser.add_argument("--query-batch-delay", type=float, default=0.5)
    parser.add_argument("--broker-count", type=int, default=None, help="number of Mosquitto brokers (default: NES_BROKER_COUNT or 1)")
    args = parser.parse_args(argv)

    experiment = (
        experiment_definition.build_experiment(broker_count=args.broker_count) if args.experiment else None
    )
    config = lib.load_config(args.nes_repo, experiment=experiment, broker_count=args.broker_count)
    install_signal_handlers()

    exit_code = 1
    report: dict = {}
    try:
        report = orchestrate(config, args)
        exit_code = 0 if report.get("ok") else 1
    except Interrupted as interruption:
        lib.log(SCRIPT, f"interrupted: {interruption}")
        exit_code = 130
    except Exception as error:  # noqa: BLE001 - report and still clean up
        lib.log(SCRIPT, f"failed: {error}")
        exit_code = 1
    finally:
        if args.keep:
            lib.log(SCRIPT, "leaving the environment running (--keep); stop it with cleanup.py")
        else:
            lib.log(SCRIPT, "cleaning up")
            cleanup.down(config)

    if report.get("prepareOnly"):
        lib.log(SCRIPT, f"prepared data: {report.get('prepared')} (no environment was started)")
    elif report:
        lib.log(SCRIPT, f"result: {'PASS' if report.get('ok') else 'FAIL'} ({config.artifacts_dir / 'report.json'})")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
