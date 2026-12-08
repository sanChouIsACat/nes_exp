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

"""Builds the charging-station experiment (network + assembled queries) as the NES `Experiment` used by the scripts."""

from __future__ import annotations

import os

from cluster import Coordinator, Experiment, ExperimentConfig
from experiment_cluster import build_cluster
from experiment_topology import build_network, load
from query_templates import assemble, load_groups


ALL_TEMPLATES = (
    "agg_current_5m",
    "agg_current_10m",
    "agg_current_20m",
    "session_total",
    "compare_20m",
    "normalize_ma",
    "filter_low_current",
)


def build_experiment(
    templates: tuple[str, ...] | None = None,
    count: int | None = None,
    broker_count: int | None = None,
) -> Experiment:
    topology, specs = load()
    network = build_network(topology, specs)
    chargers = [node.name for node in network.nodes if node.role == "charger"]
    seed, groups = load_groups()
    if templates is None:
        templates = tuple(str(group["template"]) for group in groups) or ALL_TEMPLATES
        counts = [int(group["count"]) for group in groups] or [count or 2] * len(templates)
    else:
        counts = [count or 2] * len(templates)
    queries = []
    for index, (template, instances) in enumerate(zip(templates, counts)):
        queries.extend(assemble(template, instances, chargers, seed=seed + index, namespace="exp"))
    # MGPA now supports multi-hop placement, so the sinks live on the cloud node and the operators between the
    # charger source and the cloud sink are placed on the car/edge hops.
    broker_count = broker_count if broker_count is not None else int(os.environ.get("NES_BROKER_COUNT", "1"))
    cluster = build_cluster(network, queries, operator_demand=specs.get("operator_demand"), broker_count=broker_count)
    return Experiment(
        cluster=cluster,
        coordinator=Coordinator(),
        config=ExperimentConfig(),
        queries_meta=tuple(query.to_dict() for query in queries),
    )
