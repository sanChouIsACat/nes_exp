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

"""Checks the typed experiment definition and the artifacts rendered from it."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import cluster as cluster_definition
import cluster_render
import lib
from cluster_model import Cluster, Link, Resources, Sink, Source, Worker, rate_to_mbps


def worker(name: str, **kwargs) -> Worker:
    return Worker(name=name, resources=Resources(cpus=2, mem_limit="2g"), **kwargs)


class ClusterValidationTest(unittest.TestCase):
    def test_default_cluster_is_valid(self) -> None:
        cluster = cluster_definition.build_cluster().validate()
        self.assertEqual([w.name for w in cluster.workers], ["worker-1", "temp-1", "worker-2"])
        self.assertEqual(cluster.nodes(), ["worker-1", "temp-1", "worker-2", "coordinator"])
        self.assertEqual(cluster.input_topics(), ["nes/input"])
        self.assertEqual(cluster.output_topics(), ["nes/output"])

    def test_duplicate_worker_names_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(workers=(worker("a"), worker("b", sinks=(Sink("s"),))), links=(Link("a", "b"),), query="q").validate()

    def test_cycle_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(
                workers=(worker("a", sources=(Source("i"),)), worker("b", sinks=(Sink("o"),))),
                links=(Link("a", "b"), Link("b", "a")),
                query="q",
            ).validate()

    def test_dangling_link_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(workers=(worker("a", sources=(Source("i"),)),), links=(Link("a", "ghost"),), query="q").validate()

    def test_malformed_bandwidth_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(workers=(worker("a", sources=(Source("i"),)),), links=(Link("a", "a"),), query="q").validate()
        with self.assertRaises(ValueError):
            Link("a", "b", bandwidth="20mbs").mbps()

    def test_unknown_node_kind_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(workers=(worker("a", node_kind="SPOT", sources=(Source("i"),)),), links=(), query="q").validate()

    def test_missing_sink_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(workers=(worker("a", sources=(Source("i"),)),), links=(), query="q").validate()

    def test_reserved_coordinator_name_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Cluster(workers=(worker("coordinator", sources=(Source("i"),), sinks=(Sink("o"),)),), links=(), query="q").validate()

    def test_rate_to_mbps(self) -> None:
        self.assertEqual(rate_to_mbps("20mbit"), 20)
        self.assertEqual(rate_to_mbps("1gbit"), 1000)
        self.assertEqual(rate_to_mbps("100Mbit"), 100)


class ExperimentDefinitionTest(unittest.TestCase):
    def test_coordinator_is_typed_and_explicit(self) -> None:
        coordinator = cluster_definition.coordinator()
        self.assertEqual(coordinator.node_id, "coordinator")
        self.assertEqual(coordinator.spool_directory, "/var/log/nes-experiments")
        self.assertEqual(coordinator.logtail_user_defined_id, "nes-exp-coordinator")

    def test_experiment_config_groups_runtime_sls_and_workload(self) -> None:
        config = cluster_definition.experiment_config()
        self.assertEqual(config.runtime.network, "nes-exp-net")
        self.assertEqual(config.sls.project, "nes-dev")
        self.assertEqual(config.sls.logstore_prefix, "nes")
        self.assertEqual(config.workload.publish_rate, 20.0)
        self.assertEqual(config.workload.duration_seconds, 15.0)


class RenderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = lib.load_config()
        self.cluster = self.config.cluster

    def test_topology_pins_sources_and_sinks_to_their_workers(self) -> None:
        topology = cluster_render.render_topology(self.config)
        self.assertEqual(topology["sinks"][0]["host"], "worker-2:8080")
        self.assertEqual(topology["physical"][0]["host"], "worker-1:8080")
        self.assertEqual(topology["physical"][0]["source_config"]["server_uri"], self.config.runtime.broker_host)

    def test_topology_carries_the_links_and_placement_attributes(self) -> None:
        topology = cluster_render.render_topology(self.config)
        by_host = {entry["host"]: entry for entry in topology["workers"]}
        self.assertEqual(
            by_host["worker-1:8080"]["downstream"],
            [{"host": "temp-1:8080", "bandwidth": 20}, {"host": "worker-2:8080", "bandwidth": 20}],
        )
        self.assertEqual(by_host["temp-1:8080"]["node_kind"], "TEMPORARY")
        self.assertEqual(by_host["temp-1:8080"]["energy_coefficient"], 0.1)
        self.assertEqual(topology["optimizer"]["experiment_metrics"]["node_id"], "coordinator")

    def test_compose_limits_and_volumes_come_from_the_node_attributes(self) -> None:
        compose = cluster_render.render_compose(self.config)
        temp = compose["services"]["temp-1"]
        self.assertEqual(temp["cpus"], "2")
        self.assertEqual(temp["mem_limit"], "2g")
        self.assertEqual(temp["volumes"], ["${SPOOL_DIR}/temp-1:/var/log/nes-experiments/temp-1"])
        self.assertEqual(temp["environment"]["NODE_ID"], "temp-1")
        self.assertIn("--worker.energy_coefficient=0.1", temp["command"])
        self.assertIn("--worker.query_engine.number_of_worker_threads=2", temp["command"])

    def test_ordinals_are_unique_and_one_based(self) -> None:
        compose = cluster_render.render_compose(self.config)
        ordinals = [
            next(arg for arg in service["command"] if arg.startswith("--worker.experiment_metrics.node_ordinal="))
            for service in compose["services"].values()
            if "command" in service
        ]
        self.assertEqual(len(set(ordinals)), len(ordinals))
        self.assertIn("--worker.experiment_metrics.node_ordinal=1", ordinals)

    def test_shaping_uses_the_same_bandwidth_as_the_topology(self) -> None:
        ips = {"worker-1": "10.0.0.2", "temp-1": "10.0.0.3", "worker-2": "10.0.0.4"}
        commands = cluster_render.render_shaping(self.cluster, ips)
        worker_1 = [argv for container, argv in commands if container == "nes-exp-worker-1"]
        rates = [argv[argv.index("rate") + 1] for argv in worker_1 if argv[:2] == ["tc", "class"] and "rate" in argv]
        self.assertEqual(sorted(set(rates)), ["10gbit", "20mbit"])  # default class + the two 20mbit edges
        self.assertTrue(any("10.0.0.3/32" in argv for argv in worker_1))
        self.assertTrue(any("10.0.0.4/32" in argv for argv in worker_1))

    def test_shaping_requires_ips(self) -> None:
        with self.assertRaises(ValueError):
            cluster_render.render_shaping(self.cluster, {"worker-1": "10.0.0.2"})


if __name__ == "__main__":
    unittest.main()


class PaidWorkersTest(unittest.TestCase):
    def test_zero_allocation_is_not_a_payment(self) -> None:
        import run as run_module

        summary = {"payments": {"q|temp-1:8080": {"worker": "temp-1:8080", "allocated_compute": 0}}}
        self.assertEqual(run_module.paid_temporary_workers(summary), set())

    def test_positive_allocation_is_a_payment(self) -> None:
        import run as run_module

        summary = {"payments": {"q|temp-1:8080": {"worker": "temp-1:8080", "allocated_compute": 2}}}
        self.assertEqual(run_module.paid_temporary_workers(summary), {"temp-1:8080"})
