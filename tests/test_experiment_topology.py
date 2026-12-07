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

"""Checks the flow-DAG generator against the experiment's topology rules."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import experiment_topology as topology
from experiment_topology import Edge, Network, Node, build_network, edge_ranges, load


def make(stations: int, cars: int, edges: int, clouds: int, sink: int = 1) -> Network:
    topo, specs = load()
    topo = dict(topo)
    topo.update(stations=stations, cars_per_station=cars, edge_nodes=edges, cloud_nodes=clouds, sink_cloud=sink)
    return build_network(topo, specs)


class EdgeRangeTest(unittest.TestCase):
    def test_even_split(self) -> None:
        self.assertEqual(edge_ranges(4, 2), [(1, 2), (3, 4)])

    def test_last_edge_takes_the_remainder(self) -> None:
        self.assertEqual(edge_ranges(5, 2), [(1, 2), (3, 5)])
        self.assertEqual(edge_ranges(3, 3), [(1, 1), (2, 2), (3, 3)])

    def test_auto_stations_uses_max_stations(self) -> None:
        self.assertEqual(topology.resolve_stations({"stations": "auto", "max_stations": 5}), 5)
        self.assertEqual(topology.resolve_stations({"stations": 3}), 3)

    def test_more_edges_than_stations_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            edge_ranges(2, 3)


class BuildNetworkTest(unittest.TestCase):
    def test_small_network(self) -> None:
        network = make(2, 1, 1, 1)
        names = [node.name for node in network.nodes]
        self.assertEqual(len(names), 2 + 2 + 1 + 1)  # chargers + cars + edge + cloud
        self.assertIn("charger-1", names)
        self.assertIn("car-1-1", names)
        self.assertIn("edgecomputing-1-2", names)
        self.assertIn("cloudcomputing-1", names)
        # charger->edge (2), charger->car (2), car->edge (2), edge->cloud (1)
        self.assertEqual(len(network.edges), 7)
        self.assertEqual(sum(1 for edge in network.edges if edge.dst == "cloudcomputing-1"), 1)  # the edge node

    def test_larger_network_counts(self) -> None:
        network = make(4, 2, 2, 2)
        self.assertEqual(len(network.nodes), 4 + 8 + 2 + 2)
        # charger->cars 8, charger->edge 4, car->edge 8, edge->cloud 4, cloud1->cloud2 1
        self.assertEqual(len(network.edges), 25)
        self.assertIn("edgecomputing-1-2", [node.name for node in network.nodes])
        self.assertIn("edgecomputing-3-4", [node.name for node in network.nodes])

    def test_edge_bandwidth_is_min_of_uplink_and_downlink(self) -> None:
        network = make(2, 1, 1, 1)
        by_name = network.by_name()
        for edge in network.edges:
            expected = min(by_name[edge.src].spec.up_mbps, by_name[edge.dst].spec.down_mbps)
            self.assertEqual(edge.bandwidth_mbps, expected)

    def test_network_is_acyclic(self) -> None:
        make(4, 3, 2, 3).validate()  # raises on cycles

    def test_unknown_sink_cloud_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            make(2, 1, 1, 1, sink=2)

    def test_spec_assignment_is_deterministic(self) -> None:
        first = make(4, 2, 2, 2)
        second = make(4, 2, 2, 2)
        self.assertEqual([(node.name, node.spec) for node in first.nodes], [(node.name, node.spec) for node in second.nodes])

    def test_duplicate_edges_are_not_rejected_when_unique(self) -> None:
        network = make(2, 2, 1, 1)
        pairs = [(edge.src, edge.dst) for edge in network.edges]
        self.assertEqual(len(pairs), len(set(pairs)))


if __name__ == "__main__":
    unittest.main()
