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

"""Shared plumbing for the experiment scripts: the typed experiment definition, paths, and docker helpers.

Every other script imports this module and nothing else from the experiment folder, so the boundaries stay clear:
`build.py` only builds, `env.py` only prepares the environment, `run.py` only runs the query, `cleanup.py` only tears
down, and `start.py` only sequences them.

Configuration is defined in `cluster.py` (Cluster / Coordinator / ExperimentConfig) and wrapped here into a `Config`
with the derived paths. `--nes-repo` on the command line can point at another checkout.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import time
from dataclasses import dataclass, replace
from pathlib import Path

import cluster as cluster_definition
from cluster import EXP_ROOT, Coordinator, ExperimentConfig, Experiment, SLS, Workload, Runtime
from cluster_model import Cluster

AUX_CONTAINERS = ("nes-exp-publisher", "nes-exp-subscriber", "nes-exp-cli")
EXPERIMENT_ID_FILE = "experiment_id"


@dataclass(frozen=True)
class Config:
    """The experiment definition plus the paths derived from it."""

    experiment: Experiment

    @property
    def cluster(self) -> Cluster:
        return self.experiment.cluster

    @property
    def coordinator(self) -> Coordinator:
        return self.experiment.coordinator

    @property
    def queries_meta(self) -> tuple[dict, ...]:
        return self.experiment.queries_meta

    @property
    def runtime(self) -> Runtime:
        return self.experiment.config.runtime

    @property
    def sls(self) -> SLS:
        return self.experiment.config.sls

    @property
    def workload(self) -> Workload:
        return self.experiment.config.workload

    @property
    def exp_root(self) -> Path:
        return EXP_ROOT

    @property
    def generated_dir(self) -> Path:
        return self.exp_root / "generated"

    @property
    def artifacts_dir(self) -> Path:
        return self.exp_root / "artifacts"

    @property
    def spool_dir(self) -> Path:
        return self.artifacts_dir / "spool"

    @property
    def compose_file(self) -> Path:
        return self.generated_dir / "docker-compose.yml"

    @property
    def compose_env_file(self) -> Path:
        return self.generated_dir / "compose.env"

    @property
    def topology_file(self) -> Path:
        return self.generated_dir / "topology.yaml"

    @property
    def repo(self) -> Path:
        return self.runtime.nes_repo

    @property
    def build_dir(self) -> str:
        return self.runtime.build_dir

    @property
    def uid(self) -> int:
        return os.getuid()

    @property
    def gid(self) -> int:
        return os.getgid()


def load_config(nes_repo: str | None = None, experiment=None, broker_count: int | None = None) -> Config:
    """Builds the experiment from `cluster.py` (or the given experiment definition); `--nes-repo` can point elsewhere."""
    if experiment is None:
        experiment = cluster_definition.build_experiment()
    if os.environ.get("NES_DISABLE_SLS") == "1":
        experiment = replace(
            experiment, config=replace(experiment.config, sls=replace(experiment.config.sls, enabled=False))
        )
    broker_count = broker_count if broker_count is not None else int(os.environ.get("NES_BROKER_COUNT", "1"))
    if broker_count != experiment.config.runtime.broker_count:
        experiment = replace(
            experiment, config=replace(experiment.config, runtime=replace(experiment.config.runtime, broker_count=broker_count))
        )
    if nes_repo:
        experiment = replace(
            experiment, config=replace(experiment.config, runtime=replace(experiment.config.runtime, nes_repo=Path(nes_repo)))
        )
    return Config(experiment=experiment)


def new_experiment_id(experiment_id: str | None = None) -> str:
    """The experiment id: `--experiment-id` when given, otherwise a UTC timestamp."""
    return experiment_id or time.strftime("exp-%Y%m%d-%H%M%S", time.gmtime())


def write_experiment_id(config: Config, experiment_id: str) -> None:
    config.generated_dir.mkdir(parents=True, exist_ok=True)
    (config.generated_dir / EXPERIMENT_ID_FILE).write_text(experiment_id, encoding="utf-8")


def read_experiment_id(config: Config) -> str:
    path = config.generated_dir / EXPERIMENT_ID_FILE
    return path.read_text(encoding="utf-8").strip() if path.is_file() else new_experiment_id()


def log(script: str, message: str) -> None:
    print(f"[{script}] {message}", flush=True)


def run(command: list[str] | str, *, check: bool = True, capture: bool = False, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    """Runs one command, echoing it first, so a failed experiment can be reproduced by hand."""
    argv = shlex.split(command) if isinstance(command, str) else command
    print(f"+ {' '.join(shlex.quote(part) for part in argv)}", flush=True)
    return subprocess.run(
        argv,
        check=check,
        text=True,
        capture_output=capture,
        env={**os.environ, **(env or {})},
    )


def output_of(command: list[str] | str) -> str:
    return run(command, capture=True).stdout


def docker(*args: str, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    return run(["docker", *args], check=check, capture=capture)


def compose(config: Config, *args: str, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    return run(
        [
            "docker",
            "compose",
            "--project-directory",
            str(config.exp_root),
            "--env-file",
            str(config.compose_env_file),
            "-f",
            str(config.compose_file),
            *args,
        ],
        check=check,
        capture=capture,
    )


def ensure_directories(config: Config) -> None:
    for directory in (config.generated_dir, config.artifacts_dir, config.spool_dir):
        directory.mkdir(parents=True, exist_ok=True)


def container_state(name: str) -> str:
    """Returns 'running', 'exited', ... or '' when the container does not exist."""
    result = docker("inspect", "--format", "{{.State.Status}}", name, check=False, capture=True)
    return result.stdout.strip() if result.returncode == 0 else ""


def container_failure(name: str) -> str | None:
    """Returns a diagnostic string when a container is missing or no longer running."""
    state = container_state(name)
    if state == "running":
        return None
    if not state:
        return f"{name}: container missing"
    inspect = docker(
        "inspect", "--format", "{{.State.Status}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}}",
        name, check=False, capture=True,
    ).stdout.strip()
    logs = docker("logs", "--tail", "20", name, check=False, capture=True)
    tail = ((logs.stdout or "") + (logs.stderr or ""))[-1200:]
    return f"{name}: {inspect}\n{tail}"


def container_ip(name: str) -> str:
    result = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", name, check=False, capture=True)
    return (result.stdout or "").strip()


def remove_container(name: str) -> None:
    if container_state(name):
        docker("rm", "-f", name, check=False)


def wait_for(predicate, timeout_seconds: float, description: str, interval_seconds: float = 1.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval_seconds)
    raise TimeoutError(f"timed out after {timeout_seconds:.0f}s waiting for {description}")


def log_contains(container: str, needle: str) -> bool:
    result = docker("logs", container, check=False, capture=True)
    text = (result.stdout or "") + (result.stderr or "")
    return needle in text


def json_output(command: list[str] | str) -> dict:
    return json.loads(output_of(command))
