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

"""Turns the generated network + assembled queries into the NES `Cluster` used by env.py / cluster_render.py.

Every query instance gets its own logical sources (unique names and MQTT client IDs) and its own MQTT sink on the
sink cloud node. This is what allows several queries to read the same ACN topic without one MQTT client kicking the
other off the broker.
"""

from __future__ import annotations

from cluster_model import Cluster, Link, Resources, Sink, Source, Worker
from experiment_topology import Network
from query_templates import AssembledQuery, SERIES_SCHEMA, SESSION_SCHEMA, TARIFF_SCHEMA

BROKER_PLACEHOLDER = "{broker}"
BROKER_COUNT = 1


def broker_uri(index: int, count: int) -> str:
    return BROKER_PLACEHOLDER if count == 1 else f"{BROKER_PLACEHOLDER}-{index}"


def _worker(node) -> Worker:
    return Worker(
        name=node.name,
        resources=Resources(cpus=node.spec.cpu, mem_limit=f"{node.spec.memory_gb:g}g"),
        node_kind=node.kind,
        energy_coefficient=node.alpha,
        threads=node.spec.cpu,
        memory_bytes=int(node.spec.memory_gb * 0.5 * 2**30),
    )


def _sink_schema(schema: tuple[tuple[str, str], ...]) -> tuple[tuple[str, str], ...]:
    # The YAML topology sink schema only carries the type; the NOT NULL marker of the window start is a SQL-DDL detail.
    return tuple((name, type_name.replace(" NOT NULL", "")) for name, type_name in schema)


def _integer_demand(value, name: str, minimum: int) -> int:
    if isinstance(value, float) and not value.is_integer():
        raise ValueError(f"{name} must be an integer (NES compute/memory units are not fractional), got {value}")
    result = int(value)
    if result < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {result}")
    return result


def build_cluster(
    network: Network,
    queries: list[AssembledQuery],
    broker: str = BROKER_PLACEHOLDER,
    sink_node: str | None = None,
    operator_demand: dict | None = None,
    broker_count: int = BROKER_COUNT,
) -> Cluster:
    workers = {node.name: _worker(node) for node in network.nodes}

    sources: dict[str, list[Source]] = {name: [] for name in workers}
    sinks: dict[str, list[Sink]] = {name: [] for name in workers}
    charger_names = sorted(name for name in workers if name.startswith("charger-"))
    schemas = {"series": SERIES_SCHEMA, "session": SESSION_SCHEMA, "tariff": TARIFF_SCHEMA}
    for query in queries:
        for source_name, charger, kind in zip(query.source_names, query.sources, query.source_kinds):
            if charger not in workers:
                raise ValueError(f"query {query.template}_{query.instance} references unknown charger {charger}")
            charger_index = charger_names.index(charger)
            sources[charger].append(
                Source(
                    name=source_name,
                    type="MQTT",
                    schema=schemas[kind],
                    parser={"type": "CSV", "field_delimiter": ","},
                    config={
                        "server_uri": BROKER_PLACEHOLDER,
                        "topic": f"acn/{charger.replace('-', '_')}/{kind}",
                        "client_id": source_name,
                        "qos": 1,
                    },
                    broker=broker_uri(charger_index % broker_count, broker_count),
                )
            )
        sink_worker = sink_node or f"cloudcomputing-{network.sink_cloud}"
        sink_broker = broker_uri(charger_names.index(query.sources[0]) % broker_count, broker_count)
        sinks[sink_worker].append(
            Sink(
                name=f"sink_{query.template}_{query.instance}",
                type="MQTT",
                schema=_sink_schema(query.sink_schema),
                config={
                    "output_format": "CSV",
                    "server_uri": BROKER_PLACEHOLDER,
                    "topic": query.sink_topic,
                    "client_id": f"sink_{query.template}_{query.instance}",
                    "qos": 1,
                },
                broker=sink_broker,
            )
        )

    nodes = []
    for node in network.nodes:
        nodes.append(
            Worker(
                name=node.name,
                resources=Resources(cpus=node.spec.cpu, mem_limit=f"{node.spec.memory_gb:g}g"),
                node_kind=node.kind,
                energy_coefficient=node.alpha,
                threads=node.spec.cpu,
                memory_bytes=int(node.spec.memory_gb * 0.5 * 2**30),
                sources=tuple(sources[node.name]),
                sinks=tuple(sinks[node.name]),
            )
        )

    links = tuple(Link(src=edge.src, dst=edge.dst, bandwidth=f"{edge.bandwidth_mbps}mbit") for edge in network.edges)
    optimizer = {"placement_strategy": "MGPA", "beta": 0.5, "alpha_bar": 1.0, "bid_step": 0.1}
    if operator_demand:
        optimizer["operator_compute_demand"] = _integer_demand(operator_demand.get("compute", 1), "operator_demand.compute", 1)
        optimizer["operator_memory_demand"] = _integer_demand(
            operator_demand.get("memory_bytes", 0), "operator_demand.memory_bytes", 0
        )
    cluster = Cluster(workers=tuple(nodes), links=links, queries=tuple(query.sql for query in queries), optimizer=optimizer)
    return cluster.validate()
