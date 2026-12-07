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

"""The cluster graph: the single source of truth for the compose file, the NES topology and the SLS node list.

A cluster is a directed acyclic graph. Nodes are workers (containers) that may additionally host sources and sinks;
edges are directed links with a bandwidth. Everything the scripts need is derived from this graph:

  * `scripts/cluster.py`      defines the graph of the experiment,
  * `scripts/cluster_render.py` turns it into docker-compose.yml, topology.yaml and the SLS node list,
  * `scripts/env.py` / `run.py` only consume the rendered artifacts and the graph's node/topic helpers.

The dataclasses are deliberately strict: constructing an invalid graph (duplicate names, dangling links, a cycle,
a source on a missing worker, ...) raises immediately, so a broken experiment fails before a container is started.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Iterable

VALID_NODE_KINDS = ("STABLE", "TEMPORARY")
COORDINATOR = "coordinator"


@dataclass(frozen=True)
class Resources:
    """Container limits (cgroups), not the capacity the placement model sees."""

    cpus: float = 4.0
    mem_limit: str = "4g"
    # Relative CPU weight used when containers contend. None = derive from cpus (1024 per CPU).
    cpu_shares: int | None = None


@dataclass(frozen=True)
class Shaping:
    """Optional extra latency for a worker's egress. The rate comes from the outgoing links, not from here."""

    delay: str = "0ms"
    interface: str = "eth0"


@dataclass(frozen=True)
class Source:
    name: str
    type: str = "MQTT"
    schema: tuple[tuple[str, str], ...] = (("DOUBLE", "FLOAT64"),)
    parser: dict = field(default_factory=lambda: {"type": "CSV", "field_delimiter": ","})
    config: dict = field(
        default_factory=lambda: {"server_uri": "{broker}", "topic": "nes/input", "client_id": "nes-source", "qos": 1}
    )
    broker: str | None = None


@dataclass(frozen=True)
class Sink:
    name: str
    type: str = "MQTT"
    schema: tuple[tuple[str, str], ...] = (("DOUBLE", "FLOAT64"),)
    config: dict = field(
        default_factory=lambda: {
            "output_format": "CSV",
            "server_uri": "{broker}",
            "topic": "nes/output",
            "client_id": "nes-sink",
            "qos": 1,
        }
    )
    broker: str | None = None


@dataclass(frozen=True)
class Worker:
    name: str
    resources: Resources = Resources()
    node_kind: str = "STABLE"
    energy_coefficient: float = 1.0
    max_operators: int = 10000
    # Capacity reported to the optimizer: the container limits do NOT feed the placement model.
    threads: int = 4
    memory_bytes: int = 268435456
    sources: tuple[Source, ...] = ()
    sinks: tuple[Sink, ...] = ()
    shaping: Shaping | None = None


RATE_PATTERN = re.compile(r"^(\d+(?:\.\d+)?)([mMgG])bit$")


def rate_to_mbps(rate: str) -> int:
    """Parses a tc-style rate ("20mbit", "1gbit") into the integer Mbps the topology's bandwidth field uses."""
    match = RATE_PATTERN.match(rate)
    if match is None:
        raise ValueError(f"invalid bandwidth {rate!r}; use e.g. '20mbit' or '1gbit'")
    value = float(match.group(1))
    return int(value * (1000 if match.group(2).lower() == "g" else 1))


@dataclass(frozen=True)
class Link:
    """A directed link. `bandwidth` is used both for the optimizer's placement score and for the tc limit."""

    src: str
    dst: str
    bandwidth: str = "20mbit"

    def mbps(self) -> int:
        return rate_to_mbps(self.bandwidth)


@dataclass(frozen=True)
class Cluster:
    workers: tuple[Worker, ...]
    links: tuple[Link, ...]
    query: str = ""
    queries: tuple[str, ...] = ()
    optimizer: dict = field(
        default_factory=lambda: {
            "placement_strategy": "MGPA",
            "beta": 0.5,
            "alpha_bar": 1.0,
            "bid_step": 0.1,
        }
    )

    def all_queries(self) -> tuple[str, ...]:
        """The query list (or the single legacy `query`)."""
        return self.queries or ((self.query,) if self.query else ())

    def by_name(self) -> dict[str, Worker]:
        return {worker.name: worker for worker in self.workers}

    def nodes(self) -> list[str]:
        """Every directory that receives a spool: the workers plus the coordinator that runs nes-cli."""
        return [worker.name for worker in self.workers] + [COORDINATOR]

    def input_topics(self) -> list[str]:
        return [source.config["topic"] for worker in self.workers for source in worker.sources]

    def output_topics(self) -> list[str]:
        return [sink.config["topic"] for worker in self.workers for sink in worker.sinks]

    def validate(self) -> "Cluster":
        names = [worker.name for worker in self.workers]
        if not names:
            raise ValueError("the cluster needs at least one worker")
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate worker names: {names}")
        if COORDINATOR in names:
            raise ValueError(f"'{COORDINATOR}' is reserved for the CLI node")

        known = set(names)
        for worker in self.workers:
            _validate_worker(worker)

        for link in self.links:
            if link.src not in known or link.dst not in known:
                raise ValueError(f"link {link.src}->{link.dst} references an unknown worker")
            if link.src == link.dst:
                raise ValueError(f"link {link.src}->{link.dst} is a self loop")
            rate_to_mbps(link.bandwidth)  # fail early on a malformed rate

        self._validate_acyclic()

        source_names = [source.name for worker in self.workers for source in worker.sources]
        sink_names = [sink.name for worker in self.workers for sink in worker.sinks]
        if not source_names:
            raise ValueError("the cluster needs at least one source")
        if not sink_names:
            raise ValueError("the cluster needs at least one sink")
        if len(set(source_names)) != len(source_names):
            raise ValueError(f"duplicate source names: {source_names}")
        if len(set(sink_names)) != len(sink_names):
            raise ValueError(f"duplicate sink names: {sink_names}")
        return self

    def _validate_acyclic(self) -> None:
        incoming: dict[str, int] = {worker.name: 0 for worker in self.workers}
        outgoing: dict[str, list[str]] = {worker.name: [] for worker in self.workers}
        for link in self.links:
            incoming[link.dst] += 1
            outgoing[link.src].append(link.dst)

        ready = [name for name, count in incoming.items() if count == 0]
        visited = 0
        while ready:
            current = ready.pop()
            visited += 1
            for target in outgoing[current]:
                incoming[target] -= 1
                if incoming[target] == 0:
                    ready.append(target)
        if visited != len(self.workers):
            raise ValueError("the links contain a cycle; NES only accepts a directed acyclic cluster topology")

    def descendants(self, start: str) -> set[str]:
        """Workers reachable from `start` following the links."""
        outgoing: dict[str, list[str]] = {worker.name: [] for worker in self.workers}
        for link in self.links:
            outgoing[link.src].append(link.dst)
        seen: set[str] = set()
        stack = list(outgoing.get(start, []))
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            stack.extend(outgoing.get(current, []))
        return seen

    def links_to(self, target: str) -> list[Link]:
        return [link for link in self.links if link.dst == target]


def _validate_worker(worker: Worker) -> None:
    if worker.resources.cpus <= 0:
        raise ValueError(f"worker {worker.name}: cpus must be positive")
    if worker.resources.cpu_shares is not None and worker.resources.cpu_shares < 2:
        raise ValueError(f"worker {worker.name}: cpu_shares must be >= 2")
    if not worker.name or not worker.name.replace("-", "").replace("_", "").isalnum():
        raise ValueError(f"invalid worker name {worker.name!r}; use letters, digits and '-'")
    if worker.node_kind not in VALID_NODE_KINDS:
        raise ValueError(f"worker {worker.name}: node_kind must be one of {VALID_NODE_KINDS}")
    if not 0 < worker.energy_coefficient <= 1:
        raise ValueError(f"worker {worker.name}: energy_coefficient must be in (0, 1]")
    if worker.threads < 1:
        raise ValueError(f"worker {worker.name}: threads must be positive")
    if worker.memory_bytes < 1:
        raise ValueError(f"worker {worker.name}: memory_bytes must be positive")
    for source in worker.sources:
        if not source.schema:
            raise ValueError(f"source {source.name}: schema must not be empty")
    for sink in worker.sinks:
        if not sink.schema:
            raise ValueError(f"sink {sink.name}: schema must not be empty")


def sources_of(cluster: Cluster) -> Iterable[Source]:
    for worker in cluster.workers:
        yield from worker.sources


def sinks_of(cluster: Cluster) -> Iterable[Sink]:
    for worker in cluster.workers:
        yield from worker.sinks
