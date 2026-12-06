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

"""Orchestrates the whole experiment: build -> environment -> run -> cleanup.

Ctrl+C (or SIGTERM) stops the current stage, tears the environment down and exits with 130, so an interrupted run never
leaves containers, networks or the broker behind.

Usage:
    start.py                  # build, prepare, run, clean up
    start.py --no-build       # reuse the existing binaries and image
    start.py --keep           # leave the environment running after the run
    start.py --duration 30 --rate 50
"""

from __future__ import annotations

import argparse
import signal
import sys

import build
import cleanup
import env
import experiment_definition
import lib
import run as runner

SCRIPT = "start"


class Interrupted(Exception):
    """Raised from the signal handler so the cleanup in `finally` runs."""


def install_signal_handlers() -> None:
    def handler(signum, frame):  # noqa: ARG001
        raise Interrupted(f"received signal {signum}")

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)


def orchestrate(config: lib.Config, args: argparse.Namespace) -> dict:
    lib.log(SCRIPT, "stage 1/3: build")
    if args.no_build:
        build.verify_image(config)
    else:
        build.compile_binaries(config, args.jobs)
        build.build_image(config)
        build.verify_image(config)

    lib.log(SCRIPT, "stage 2/3: environment")
    env.up(config, args.experiment_id)

    lib.log(SCRIPT, "stage 3/3: run")
    duration = args.duration if args.duration is not None else config.workload.duration_seconds
    rate = args.rate if args.rate is not None else config.workload.publish_rate
    return runner.run(config, duration, rate, args.replay_data, args.replay_speed, args.replay_max_events)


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
    parser.add_argument("--replay-data", help="prepared ACN directory to replay")
    parser.add_argument("--replay-speed", type=float, default=600.0)
    parser.add_argument("--replay-max-events", type=int, default=0)
    args = parser.parse_args(argv)

    experiment = experiment_definition.build_experiment() if args.experiment else None
    config = lib.load_config(args.nes_repo, experiment=experiment)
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

    if report:
        lib.log(SCRIPT, f"result: {'PASS' if report.get('ok') else 'FAIL'} ({config.artifacts_dir / 'report.json'})")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
