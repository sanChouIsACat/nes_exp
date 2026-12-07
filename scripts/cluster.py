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

"""The experiment definition: the cluster graph, the coordinator node and the experiment settings.

This file is the single place to edit. It exposes three strongly typed functions:

    build_cluster()      -> Cluster          the physical cluster: workers, sources/sinks, directed links
    coordinator()        -> Coordinator      the nes-cli node that runs the optimizer and writes its metrics
    experiment_config()  -> ExperimentConfig the remaining settings: runtime, SLS, workload

`build_experiment()` combines them; the scripts only consume the result. There is no `config/exp.env` any more,
so a typo in a setting fails at import time instead of silently falling back to a default.

    python3 scripts/cluster.py        # prints the whole experiment definition as JSON
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from cluster_model import Cluster, Link, Resources, Shaping, Sink, Source, Worker

EXP_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Coordinator:
    """The nes-cli container: submits the query, writes placement/payment records and runs its own LogTail."""

    node_id: str = "coordinator"
    node_ordinal: int = 0
    spool_directory: str = "/var/log/nes-experiments"
    drain_interval_ms: int = 10
    logtail_user_defined_id: str = "nes-exp-coordinator"


@dataclass(frozen=True)
class SLS:
    enabled: bool = True
    endpoint: str = "https://cn-chengdu.log.aliyuncs.com"
    project: str = "nes-dev"
    logstore_prefix: str = "nes"
    ttl: int = 30
    account_id: str = "1379040173645279"
    region: str = "cn-chengdu"
    group_prefix: str = "nes-exp-"
    config_prefix: str = "nes-exp-metrics-"
    sdk_path: Path = EXP_ROOT / ".deps"


@dataclass(frozen=True)
class Workload:
    publish_rate: float = 20.0
    publish_value: str = "0.5"
    duration_seconds: float = 15.0


def _default_nes_repo() -> Path:
    for name in ("nes_kernel", "nebulastream"):
        candidate = EXP_ROOT.parent / name
        if (candidate / "CMakeLists.txt").is_file():
            return candidate
    return EXP_ROOT.parent / "nebulastream"


@dataclass(frozen=True)
class Runtime:
    nes_repo: Path = field(default_factory=_default_nes_repo)
    build_dir: str = "cmake-build-debug"
    dev_image: str = "nebulastream/nes-development:local"
    runtime_image: str = "nes-exp-runtime:local"
    broker_image: str = "eclipse-mosquitto:2"
    logtail_image: str = "registry.cn-hangzhou.aliyuncs.com/log-service/logtail:latest"
    apt_mirror: str = "http://mirrors.aliyun.com/ubuntu"
    network: str = "nes-exp-net"
    broker_container: str = "nes-exp-mqtt"
    broker_host: str = "nes-exp-mqtt"
    broker_count: int = 4


@dataclass(frozen=True)
class ExperimentConfig:
    runtime: Runtime = field(default_factory=Runtime)
    sls: SLS = field(default_factory=SLS)
    workload: Workload = field(default_factory=Workload)


@dataclass(frozen=True)
class Experiment:
    cluster: Cluster
    coordinator: Coordinator
    config: ExperimentConfig
    queries_meta: tuple[dict, ...] = ()


def build_cluster() -> Cluster:
    worker_1 = Worker(
        name="worker-1",
        resources=Resources(cpus=4, mem_limit="4g"),
        threads=4,
        memory_bytes=268435456,
        sources=(Source(name="MQTT_IN"),),
    )
    temp_1 = Worker(
        name="temp-1",
        resources=Resources(cpus=2, mem_limit="2g"),
        node_kind="TEMPORARY",
        energy_coefficient=0.1,
        threads=2,
        memory_bytes=134217728,
        shaping=Shaping(delay="0ms"),
    )
    worker_2 = Worker(
        name="worker-2",
        resources=Resources(cpus=4, mem_limit="4g"),
        threads=4,
        memory_bytes=268435456,
        sinks=(Sink(name="MQTT_OUT"),),
    )
    return Cluster(
        workers=(worker_1, temp_1, worker_2),
        links=(
            Link(src="worker-1", dst="temp-1", bandwidth="20mbit"),
            Link(src="worker-1", dst="worker-2", bandwidth="20mbit"),
            Link(src="temp-1", dst="worker-2", bandwidth="20mbit"),
        ),
        query="SELECT * FROM MQTT_IN WHERE DOUBLE > 0.0 INTO MQTT_OUT",
    )


def coordinator() -> Coordinator:
    return Coordinator()


def experiment_config() -> ExperimentConfig:
    return ExperimentConfig()


def build_experiment() -> Experiment:
    return Experiment(cluster=build_cluster().validate(), coordinator=coordinator(), config=experiment_config())


if __name__ == "__main__":
    experiment = build_experiment()
    cluster = experiment.cluster
    print(
        json.dumps(
            {
                "cluster": {
                    "workers": [
                        {
                            "name": worker.name,
                            "cpus": worker.resources.cpus,
                            "mem_limit": worker.resources.mem_limit,
                            "node_kind": worker.node_kind,
                            "energy_coefficient": worker.energy_coefficient,
                            "threads": worker.threads,
                            "memory_bytes": worker.memory_bytes,
                            "sources": [source.name for source in worker.sources],
                            "sinks": [sink.name for sink in worker.sinks],
                        }
                        for worker in cluster.workers
                    ],
                    "links": [
                        {"src": link.src, "dst": link.dst, "bandwidth": link.bandwidth, "mbps": link.mbps()}
                        for link in cluster.links
                    ],
                    "query": cluster.query,
                    "nodes": cluster.nodes(),
                    "input_topics": cluster.input_topics(),
                    "output_topics": cluster.output_topics(),
                },
                "coordinator": experiment.coordinator.__dict__,
                "runtime": {key: str(value) for key, value in experiment.config.runtime.__dict__.items()},
                "sls": {key: str(value) for key, value in experiment.config.sls.__dict__.items()},
                "workload": experiment.config.workload.__dict__,
            },
            indent=2,
        )
    )
