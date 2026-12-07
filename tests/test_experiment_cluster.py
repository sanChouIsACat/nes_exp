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

"""Checks the NES Cluster built from the generated network and assembled queries."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from experiment_cluster import build_cluster
from experiment_topology import build_network, load
from query_templates import assemble


class ExperimentClusterTest(unittest.TestCase):
    def setUp(self) -> None:
        topology, specs = load()
        topology = dict(topology)
        topology["stations"] = 2  # keep the fixed-size assertions independent of the auto default
        self.network = build_network(topology, specs)
        self.chargers = [node.name for node in self.network.nodes if node.role == "charger"]

    def test_workers_links_and_queries(self) -> None:
        queries = assemble("agg_current_5m", 2, self.chargers, seed=1, namespace="n")
        cluster = build_cluster(self.network, queries)
        self.assertEqual(len(cluster.workers), 6)
        self.assertEqual(len(cluster.all_queries()), 2)
        self.assertEqual(len(cluster.links), 7)

    def test_sources_and_sinks_are_attached_to_the_right_nodes(self) -> None:
        queries = assemble("agg_current_5m", 2, self.chargers, seed=1, namespace="n")
        cluster = build_cluster(self.network, queries)
        by_name = cluster.by_name()
        for query in queries:
            source_name = query.source_names[0]
            self.assertTrue(any(source.name == source_name for source in by_name[query.sources[0]].sources))
            self.assertTrue(any(sink.name == f"sink_{query.template}_{query.instance}" for sink in by_name["cloudcomputing-1"].sinks))

    def test_source_client_ids_are_unique_per_query_instance(self) -> None:
        queries = assemble("agg_current_5m", 2, self.chargers, seed=1, namespace="n")
        cluster = build_cluster(self.network, queries)
        client_ids = [source.config["client_id"] for worker in cluster.workers for source in worker.sources]
        self.assertEqual(len(client_ids), len(set(client_ids)))
        topics = [source.config["topic"] for worker in cluster.workers for source in worker.sources]
        self.assertTrue(all(topic.startswith("acn/") for topic in topics))

    def test_sink_topics_are_template_instance(self) -> None:
        queries = assemble("filter_low_current", 1, self.chargers, seed=1, namespace="n")
        cluster = build_cluster(self.network, queries)
        sinks = [sink for worker in cluster.workers for sink in worker.sinks]
        self.assertEqual([sink.config["topic"] for sink in sinks], [f"filter_low_current_0"])

    def test_operator_demand_reaches_the_optimizer(self) -> None:
        queries = assemble("agg_current_5m", 1, self.chargers, seed=1, namespace="n")
        cluster = build_cluster(self.network, queries, operator_demand={"compute": 2, "memory_bytes": 1048576})
        self.assertEqual(cluster.optimizer["operator_compute_demand"], 2)
        self.assertEqual(cluster.optimizer["operator_memory_demand"], 1048576)

    def test_cpu_shares_are_proportional_to_cpus(self) -> None:
        from cluster_render import shares_for_cpus

        self.assertEqual(shares_for_cpus(1), 1024)
        self.assertEqual(shares_for_cpus(2), 2048)
        self.assertEqual(shares_for_cpus(10), 10240)
        self.assertEqual(shares_for_cpus(0.5), 512)

    def test_fractional_operator_demand_is_rejected(self) -> None:
        queries = assemble("agg_current_5m", 1, self.chargers, seed=1, namespace="n")
        with self.assertRaises(ValueError):
            build_cluster(self.network, queries, operator_demand={"compute": 0.5, "memory_bytes": 0})

    def test_capacity_mapping(self) -> None:
        queries = assemble("agg_current_5m", 1, self.chargers, seed=1, namespace="n")
        cluster = build_cluster(self.network, queries)
        node = next(node for node in self.network.nodes if node.name == "charger-1")
        charger = cluster.by_name()["charger-1"]
        self.assertEqual(charger.threads, node.spec.cpu)
        self.assertEqual(charger.memory_bytes, int(node.spec.memory_gb * 0.5 * 2**30))


if __name__ == "__main__":
    unittest.main()
