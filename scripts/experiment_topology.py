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

"""Builds the experiment's physical network (nodes + directed links) from `experiment/topology.yaml` and
`experiment/specs.yaml`.

NES needs a directed acyclic `downstream` graph, so this is the flow-DAG approximation of the charging-station
topology (decision Q1-A):

    charger_i      -> car_i_b            (every car of the station)
    charger_i      -> edgecomputing_j    (the edge node that covers station i)
    car_i_b        -> edgecomputing_j
    edgecomputing_j-> cloudComputing_k   (every cloud node)
    cloudComputing_k -> cloudComputing_sink  (k != sink)

The station-local full mesh, the edge<->station bidirectionality and the cloud full mesh are intentionally not
encoded; the DAG only keeps the direction data flows in. This module is pure (no Docker, no NES): the tests check
node/edge counts, IDs, the edge ranges, the bandwidth rule and acyclicity.
"""

from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass
from pathlib import Path

import yaml

EXP_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TOPOLOGY = EXP_ROOT / "experiment" / "topology.yaml"
DEFAULT_SPECS = EXP_ROOT / "experiment" / "specs.yaml"


@dataclass(frozen=True)
class DeviceSpec:
    cpu: int
    memory_gb: float
    up_mbps: int
    down_mbps: int


@dataclass(frozen=True)
class Node:
    name: str
    role: str  # charger | car | edge | cloud
    kind: str  # STABLE | TEMPORARY
    spec: DeviceSpec
    alpha: float
    station: int | None = None


@dataclass(frozen=True)
class Edge:
    src: str
    dst: str
    bandwidth_mbps: int


@dataclass(frozen=True)
class Network:
    nodes: tuple[Node, ...]
    edges: tuple[Edge, ...]
    stations: int
    cars_per_station: int
    edge_nodes: int
    cloud_nodes: int
    sink_cloud: int
    data: dict

    def by_name(self) -> dict[str, Node]:
        return {node.name: node for node in self.nodes}

    def validate(self) -> "Network":
        names = [node.name for node in self.nodes]
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate node names: {names}")
        known = set(names)
        outgoing: dict[str, list[str]] = {name: [] for name in names}
        for edge in self.edges:
            if edge.src not in known or edge.dst not in known:
                raise ValueError(f"edge {edge.src}->{edge.dst} references an unknown node")
            if edge.src == edge.dst:
                raise ValueError(f"edge {edge.src}->{edge.dst} is a self loop")
            outgoing[edge.src].append(edge.dst)
        self._validate_acyclic(outgoing)
        return self

    def _validate_acyclic(self, outgoing: dict[str, list[str]]) -> None:
        indegree = {name: 0 for name in outgoing}
        for targets in outgoing.values():
            for target in targets:
                indegree[target] += 1
        ready = [name for name, degree in indegree.items() if degree == 0]
        visited = 0
        while ready:
            current = ready.pop()
            visited += 1
            for target in outgoing[current]:
                indegree[target] -= 1
                if indegree[target] == 0:
                    ready.append(target)
        if visited != len(outgoing):
            raise ValueError("the flow graph contains a cycle")


def resolve_stations(topology: dict) -> int:
    """Explicit A, or `auto` meaning up to `max_stations` (the data selector fills the rest from the fallback folders)."""
    value = topology.get("stations", 1)
    if isinstance(value, str) and value.strip().lower() == "auto":
        return int(topology.get("max_stations", 8))
    return int(value)


def load(path_topology: Path = DEFAULT_TOPOLOGY, path_specs: Path = DEFAULT_SPECS) -> tuple[dict, dict]:
    topology = yaml.safe_load(path_topology.read_text(encoding="utf-8"))
    specs = yaml.safe_load(path_specs.read_text(encoding="utf-8"))
    return topology, specs


def _spec(raw: dict) -> DeviceSpec:
    return DeviceSpec(cpu=int(raw["cpu"]), memory_gb=float(raw["memory_gb"]), up_mbps=int(raw["up_mbps"]), down_mbps=int(raw["down_mbps"]))


def edge_ranges(stations: int, edge_nodes: int) -> list[tuple[int, int]]:
    """Consecutive station ranges: the first C-1 edges get floor(A/C), the last gets the remainder."""
    if edge_nodes < 1:
        raise ValueError("edge_nodes must be positive")
    if edge_nodes > stations:
        raise ValueError("edge_nodes must not exceed stations (would leave an edge without stations)")
    base = stations // edge_nodes
    ranges = []
    for index in range(1, edge_nodes + 1):
        start = (index - 1) * base + 1
        end = index * base if index < edge_nodes else stations
        ranges.append((start, end))
    return ranges


def build_network(topology: dict, specs: dict) -> Network:
    stations = resolve_stations(topology)
    cars = int(topology["cars_per_station"])
    edge_nodes = int(topology["edge_nodes"])
    cloud_nodes = int(topology["cloud_nodes"])
    sink_cloud = int(topology.get("sink_cloud", 1))
    if not 1 <= sink_cloud <= cloud_nodes:
        raise ValueError("sink_cloud must be within 1..cloud_nodes")

    rng = random.Random(int(topology.get("seed", 1)))
    charger_specs = [_spec(raw) for raw in specs["charger_specs"]]
    car_specs = [_spec(raw) for raw in specs["car_specs"]]
    edge_spec = _spec(specs["edge_spec"])
    cloud_spec = _spec(specs["cloud_spec"])
    alpha = specs.get("alpha", {})
    charger_alpha = float(alpha.get("charger", 1.0))
    car_alpha = float(alpha.get("car", 0.1))
    edge_alpha = float(alpha.get("edge", 1.0))
    cloud_alpha = float(alpha.get("cloud", 1.0))

    nodes: list[Node] = []
    for station in range(1, stations + 1):
        nodes.append(Node(f"charger-{station}", "charger", "STABLE", rng.choice(charger_specs), charger_alpha, station))
        for car in range(1, cars + 1):
            nodes.append(Node(f"car-{station}-{car}", "car", "TEMPORARY", rng.choice(car_specs), car_alpha, station))
    ranges = edge_ranges(stations, edge_nodes)
    for index, (start, end) in enumerate(ranges, start=1):
        nodes.append(Node(f"edgecomputing-{start}-{end}", "edge", "STABLE", edge_spec, edge_alpha, None))
    for index in range(1, cloud_nodes + 1):
        nodes.append(Node(f"cloudcomputing-{index}", "cloud", "STABLE", cloud_spec, cloud_alpha, None))

    by_name = {node.name: node for node in nodes}
    owner_of_station = {}
    for (start, end), index in zip(ranges, range(1, edge_nodes + 1)):
        for station in range(start, end + 1):
            owner_of_station[station] = f"edgecomputing-{start}-{end}"

    edges: list[Edge] = []

    def add(src: str, dst: str) -> None:
        source, target = by_name[src], by_name[dst]
        bandwidth = min(source.spec.up_mbps, target.spec.down_mbps)
        edges.append(Edge(src, dst, bandwidth))

    for station in range(1, stations + 1):
        edge = owner_of_station[station]
        add(f"charger-{station}", edge)
        for car in range(1, cars + 1):
            add(f"charger-{station}", f"car-{station}-{car}")
            add(f"car-{station}-{car}", edge)
    for edge in (f"edgecomputing-{start}-{end}" for start, end in ranges):
        for cloud in range(1, cloud_nodes + 1):
            add(edge, f"cloudcomputing-{cloud}")
    for cloud in range(1, cloud_nodes + 1):
        if cloud != sink_cloud:
            add(f"cloudcomputing-{cloud}", f"cloudcomputing-{sink_cloud}")

    network = Network(
        nodes=tuple(nodes),
        edges=tuple(edges),
        stations=stations,
        cars_per_station=cars,
        edge_nodes=edge_nodes,
        cloud_nodes=cloud_nodes,
        sink_cloud=sink_cloud,
        data=topology.get("data", {}),
    )
    return network.validate()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topology", type=Path, default=DEFAULT_TOPOLOGY)
    parser.add_argument("--specs", type=Path, default=DEFAULT_SPECS)
    args = parser.parse_args(argv)
    topology, specs = load(args.topology, args.specs)
    network = build_network(topology, specs)
    print(
        json.dumps(
            {
                "nodes": [
                    {
                        "name": node.name,
                        "role": node.role,
                        "kind": node.kind,
                        "alpha": node.alpha,
                        "spec": node.spec.__dict__,
                        "station": node.station,
                    }
                    for node in network.nodes
                ],
                "edges": [edge.__dict__ for edge in network.edges],
                "sink": f"cloudcomputing-{network.sink_cloud}",
                "data": network.data,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
