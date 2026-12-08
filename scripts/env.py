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

"""Prepares the experiment environment from the typed definition in `cluster.py`.

It renders `generated/docker-compose.yml`, `generated/topology.yaml` and `generated/compose.env`, creates the docker
network, the per-kind SLS logstores and the per-node machine groups/configs, starts the compose stack, waits until every worker
accepts queries, and installs the per-edge bandwidth limits with tc inside the workers.

Usage:
    env.py up
    env.py status
"""

from __future__ import annotations

import argparse
import shutil
import time

import cluster_render
import experiment_definition
import lib
import sls

SCRIPT = "env"


def container_name(worker_name: str) -> str:
    return f"nes-exp-{worker_name}"


def ensure_network(config: lib.Config) -> None:
    name = config.runtime.network
    if lib.docker("network", "inspect", name, check=False, capture=True).returncode != 0:
        lib.docker("network", "create", name, capture=True)
        lib.log(SCRIPT, f"created network {name}")


def wait_until_ready(config: lib.Config, timeout_seconds: float = 180.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    workers = [container_name(worker.name) for worker in config.cluster.workers]
    while time.monotonic() < deadline:
        for container in workers:
            failure = lib.container_failure(container)
            if failure:
                raise SystemExit(f"worker died while starting:\n{failure}")
        if all(lib.log_contains(container, "Server listening") for container in workers):
            for container in workers:
                lib.log(SCRIPT, f"{container} is up")
            return
        time.sleep(1)
    raise TimeoutError(f"timed out after {timeout_seconds:.0f}s waiting for workers")


def apply_shaping(config: lib.Config) -> None:
    """Installs one HTB class per outgoing link, so the enforced rate equals the optimizer's link bandwidth."""
    ip_of = {worker.name: lib.container_ip(container_name(worker.name)) for worker in config.cluster.workers}
    for container, argv in cluster_render.render_shaping(config.cluster, ip_of):
        if argv[:2] == ["tc", "qdisc"] and "del" in argv:
            lib.docker("exec", "-u", "0", container, *argv, check=False, capture=True)
        else:
            lib.docker("exec", "-u", "0", container, *argv, capture=True)
    for link in config.cluster.links:
        lib.log(SCRIPT, f"shaped {link.src}->{link.dst} at {link.bandwidth}")


def up(config: lib.Config, experiment_id: str | None = None) -> None:
    lib.ensure_directories(config)
    experiment_id = lib.new_experiment_id(experiment_id)
    lib.write_experiment_id(config, experiment_id)

    nodes = cluster_render.write_artifacts(config, experiment_id)
    lib.log(SCRIPT, f"rendered compose/topology for {len(config.cluster.workers)} workers, nodes={nodes}")

    shutil.rmtree(config.spool_dir, ignore_errors=True)
    for node in nodes:
        (config.spool_dir / node).mkdir(parents=True, exist_ok=True)

    ensure_network(config)

    if config.sls.enabled:
        sls.setup(config, experiment_id, nodes)

    lib.log(SCRIPT, "starting the compose stack (broker + workers)")
    lib.compose(config, "up", "-d", "--remove-orphans", "--force-recreate")
    wait_until_ready(config)
    apply_shaping(config)
    lib.log(SCRIPT, f"environment ready (experiment {experiment_id})")


def status(config: lib.Config) -> None:
    lib.compose(config, "ps")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("up", "status"))
    parser.add_argument("--experiment-id", help="experiment id (default: exp-<UTC timestamp>)")
    parser.add_argument("--experiment", action="store_true", help="use experiment/topology.yaml instead of the default graph")
    args = parser.parse_args(argv)

    experiment = experiment_definition.build_experiment() if args.experiment else None
    config = lib.load_config(experiment=experiment)
    if args.action == "up":
        up(config, args.experiment_id)
    else:
        status(config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
