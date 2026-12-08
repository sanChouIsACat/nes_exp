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

"""Renders the typed experiment definition into docker-compose, the NES topology and the tc shaping commands.

Nothing here reads files or Docker: it is a pure transformation from `Cluster` / `Coordinator` / `Runtime`, which
keeps it testable and makes `env.py` a thin executor.
"""

from __future__ import annotations

from typing import Mapping

import yaml

import lib
from cluster_model import Cluster, COORDINATOR, Link, Sink, Source, Worker

SPOOL_ROOT = "/var/log/nes-experiments"
GRPC_PORT = 8080
DATA_PORT = 9090
DEFAULT_CLASS = 999
UNLIMITED_RATE = "10gbit"


def schema_to_yaml(schema: tuple[tuple[str, str], ...]) -> list[dict]:
    return [{"name": name, "type": type_name} for name, type_name in schema]


def render_topology(config: "lib.Config") -> dict:
    cluster = config.cluster
    coordinator = config.coordinator
    broker = config.runtime.broker_host

    def broker_for(placeholder: str | None) -> str:
        return (placeholder or "{broker}").replace("{broker}", broker)
    sinks = []
    logical = []
    physical = []
    workers = []

    for worker in cluster.workers:
        for sink in worker.sinks:
            sinks.append(
                {
                    "name": sink.name,
                    "host": f"{worker.name}:{GRPC_PORT}",
                    "schema": schema_to_yaml(sink.schema),
                    "type": sink.type,
                    "config": {key: _expand(value, broker_for(sink.broker)) for key, value in sink.config.items()},
                }
            )
        for source in worker.sources:
            logical.append({"name": source.name, "schema": schema_to_yaml(source.schema)})
            physical.append(
                {
                    "logical": source.name,
                    "host": f"{worker.name}:{GRPC_PORT}",
                    "parser_config": dict(source.parser),
                    "type": source.type,
                    "source_config": {key: _expand(value, broker_for(source.broker)) for key, value in source.config.items()},
                }
            )
        downstream = [
            {"host": f"{link.dst}:{GRPC_PORT}", "bandwidth": link.mbps()}
            for link in cluster.links
            if link.src == worker.name
        ]
        entry = {
            "host": f"{worker.name}:{GRPC_PORT}",
            "data_address": f"{worker.name}:{DATA_PORT}",
            "max_operators": worker.max_operators,
            "node_kind": worker.node_kind,
            "energy_coefficient": worker.energy_coefficient,
        }
        if downstream:
            entry["downstream"] = downstream
        workers.append(entry)

    optimizer = dict(cluster.optimizer)
    optimizer["experiment_metrics"] = {
        "enabled": True,
        "spool_directory": coordinator.spool_directory,
        "node_id": coordinator.node_id,
        "node_ordinal": coordinator.node_ordinal,
        "drain_interval_ms": coordinator.drain_interval_ms,
    }

    queries = cluster.all_queries()
    query_field = queries[0].strip() + "\n" if len(queries) == 1 else [query.strip() + "\n" for query in queries]
    return {
        "query": query_field,
        "sinks": sinks,
        "logical": logical,
        "physical": physical,
        "workers": workers,
        "optimizer": optimizer,
    }


def shares_for_cpus(cpus: float) -> int:
    """Proportional cgroup CPU weight: 1024 per CPU, clamped to Docker's minimum of 2."""
    return max(2, int(round(float(cpus) * 1024)))


def _expand(value: str, broker: str) -> str:
    return value.replace("{broker}", broker) if isinstance(value, str) else value


def render_compose(config: "lib.Config") -> dict:
    cluster = config.cluster
    runtime = config.runtime
    sls = config.sls
    services: dict[str, dict] = {}
    for index in range(runtime.broker_count):
        name = runtime.broker_container if runtime.broker_count == 1 else f"{runtime.broker_container}-{index}"
        host = runtime.broker_host if runtime.broker_count == 1 else f"{runtime.broker_host}-{index}"
        services[f"mqtt-{index}"] = {
            "image": runtime.broker_image,
            "logging": {"driver": "json-file", "options": {"max-size": "20m", "max-file": "1"}},
            "container_name": name,
            "hostname": host,
            "networks": ["exp"],
            "restart": "no",
            **(
                {"configs": [{"source": "mosquitto_conf", "target": "/mosquitto/config/mosquitto.conf"}]}
                if "mosquitto" in runtime.broker_image
                else {"environment": {"EMQX_ALLOW_ANONYMOUS": "true"}}
            ),
        }
    broker_names = [f"mqtt-{index}" for index in range(runtime.broker_count)]

    for ordinal, worker in enumerate(cluster.workers, start=1):
        services[worker.name] = {
            "image": runtime.runtime_image,
            "logging": {"driver": "json-file", "options": {"max-size": "30m", "max-file": "1"}},
            "container_name": f"nes-exp-{worker.name}",
            "hostname": worker.name,
            "networks": ["exp"],
            "user": "${RUN_UID}:${RUN_GID}",
            "working_dir": "/tmp",
            "entrypoint": ["/opt/nes/bin/worker-entrypoint.sh"],
            "environment": {
                "HOME": "/tmp",
                "ALIYUN_LOGTAIL_USER_ID": sls.account_id,
                "ALIYUN_LOGTAIL_USER_DEFINED_ID": f"nes-exp-{worker.name}",
                "ALIYUN_LOGTAIL_CONFIG": f"/etc/ilogtail/conf/{sls.region}-internet/ilogtail_config.json",
                "EXPERIMENT_ID": "${EXPERIMENT_ID}",
                "NODE_ID": worker.name,
            },
            "cpus": str(worker.resources.cpus),
            "cpu_shares": worker.resources.cpu_shares or shares_for_cpus(worker.resources.cpus),
            "mem_limit": worker.resources.mem_limit,
            "stop_grace_period": "30s",
            "cap_add": ["NET_ADMIN"],
            "volumes": [
                f"${{SPOOL_DIR}}/{worker.name}:{SPOOL_ROOT}/{worker.name}",
                f"{config.exp_root}/docker/worker-entrypoint.sh:/opt/nes/bin/worker-entrypoint.sh:ro",
            ],
            "depends_on": broker_names,
            "command": worker_command(worker, ordinal),
        }

    return {
        "name": "nes-experiments",
        "services": services,
        **(
            {"configs": {"mosquitto_conf": {"content": "listener 1883\nallow_anonymous true\nmax_queued_messages 0\n"}}}
            if "mosquitto" in runtime.broker_image
            else {}
        ),
        "networks": {"exp": {"name": runtime.network, "external": True}},
    }


def worker_command(worker: Worker, ordinal: int) -> list[str]:
    return [
        "/opt/nes/bin/nes-single-node-worker",
        "--",
        f"--grpc=[::]:{GRPC_PORT}",
        f"--data_address={worker.name}:{DATA_PORT}",
        f"--worker.node_kind={worker.node_kind}",
        f"--worker.energy_coefficient={worker.energy_coefficient}",
        f"--worker.query_engine.number_of_worker_threads={worker.threads}",
        f"--worker.total_memory_in_bytes={worker.memory_bytes}",
        "--worker.experiment_metrics.enabled=true",
        f"--worker.experiment_metrics.spool_directory={SPOOL_ROOT}",
        f"--worker.experiment_metrics.node_id={worker.name}",
        f"--worker.experiment_metrics.node_ordinal={ordinal}",
    ]


def render_shaping(cluster: Cluster, ip_of: Mapping[str, str]) -> list[tuple[str, list[str]]]:
    """Per-worker tc commands implementing the graph's bandwidth: one HTB class per outgoing edge.

    Returns `(container, argv)` pairs; `argv` is the tc command to run inside the container. The rate of each class is
    exactly the link's bandwidth, so the optimizer's number and the enforced limit cannot drift apart.
    """
    commands: list[tuple[str, list[str]]] = []
    for worker in cluster.workers:
        outgoing = [link for link in cluster.links if link.src == worker.name]
        if not outgoing:
            continue
        interface = worker.shaping.interface if worker.shaping else "eth0"
        container = f"nes-exp-{worker.name}"
        commands.append((container, ["tc", "qdisc", "del", "dev", interface, "root"]))
        commands.append(
            (container, ["tc", "qdisc", "add", "dev", interface, "root", "handle", "1:", "htb", "default", str(DEFAULT_CLASS)])
        )
        commands.append(
            (
                container,
                ["tc", "class", "add", "dev", interface, "parent", "1:", "classid", f"1:{DEFAULT_CLASS}",
                 "htb", "rate", UNLIMITED_RATE, "ceil", UNLIMITED_RATE],
            )
        )
        for index, link in enumerate(outgoing, start=10):
            target = ip_of.get(link.dst, "")
            if not target:
                raise ValueError(f"cannot shape {worker.name}->{link.dst}: no IP for {link.dst}")
            commands.append(
                (
                    container,
                    ["tc", "class", "add", "dev", interface, "parent", "1:", "classid", f"1:{index}",
                     "htb", "rate", link.bandwidth, "ceil", link.bandwidth],
                )
            )
            commands.append(
                (
                    container,
                    ["tc", "filter", "add", "dev", interface, "parent", "1:", "protocol", "ip", "prio", str(index),
                     "u32", "match", "ip", "dst", f"{target}/32", "flowid", f"1:{index}"],
                )
            )
            if worker.shaping and worker.shaping.delay not in ("0", "0ms"):
                commands.append(
                    (
                        container,
                        ["tc", "qdisc", "add", "dev", interface, "parent", f"1:{index}", "handle", f"{index}:",
                         "netem", "delay", worker.shaping.delay],
                    )
                )
    return commands


COMPOSE_ENV = """\
RUNTIME_IMAGE={runtime_image}
SPOOL_DIR={spool_dir}
NETWORK={network}
RUN_UID={uid}
RUN_GID={gid}
BROKER_CONTAINER={broker_container}
BROKER_HOST={broker_host}
SLS_ACCOUNT_ID={sls_account_id}
SLS_REGION={sls_region}
EXPERIMENT_ID={experiment_id}
"""


def write_artifacts(config: lib.Config, experiment_id: str) -> list[str]:
    """Writes generated/docker-compose.yml, generated/topology.yaml and generated/compose.env; returns the nodes."""
    config.cluster.validate()
    generated = config.generated_dir
    generated.mkdir(parents=True, exist_ok=True)

    topology = render_topology(config)
    (generated / "topology.yaml").write_text(
        yaml.safe_dump(topology, sort_keys=False, default_flow_style=False), encoding="utf-8"
    )

    compose = render_compose(config)
    (generated / "docker-compose.yml").write_text(
        yaml.safe_dump(compose, sort_keys=False, default_flow_style=False), encoding="utf-8"
    )

    (generated / "compose.env").write_text(
        COMPOSE_ENV.format(
            runtime_image=config.runtime.runtime_image,
            spool_dir=config.spool_dir,
            network=config.runtime.network,
            uid=config.uid,
            gid=config.gid,
            broker_container=config.runtime.broker_container,
            broker_host=config.runtime.broker_host,
            sls_account_id=config.sls.account_id,
            sls_region=config.sls.region,
            experiment_id=experiment_id,
        ),
        encoding="utf-8",
    )
    return config.cluster.nodes()
