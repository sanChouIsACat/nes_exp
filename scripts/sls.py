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

"""Prepares and verifies the Aliyun SLS side of the experiment.

`setup` creates one logstore per record kind with every field indexed, one machine group per node and one LogTail
config per (node, kind) pointing at that node's `export/` directory, so the agents baked into the worker image can
fetch their config on start. `verify` counts what actually arrived in each kind's logstore, so a run can only pass
when the logs are really there.

Credentials are taken from SLS_AK / SLS_SK in the environment; they are never read from the experiment definition.

Usage:
    sls.py setup
    sls.py verify --query-id <id> --since <epoch-seconds> [--timeout 120]
    sls.py clean                     # remove the groups/configs this script created
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import lib

SCRIPT = "sls"


def load_sdk(config: lib.Config):
    sdk_path = str(config.sls.sdk_path)
    if sdk_path and sdk_path not in sys.path:
        sys.path.insert(0, sdk_path)
    try:
        from aliyun.log import LogClient
    except ImportError as error:  # pragma: no cover - depends on the host
        raise SystemExit(
            "aliyun-log-python-sdk is missing; install it with\n"
            f"  pip3 install --target {sdk_path or '<dir>'} aliyun-log-python-sdk\n"
            "and point SLS_SDK_PATH at that directory"
        ) from error
    return LogClient


def client(config: lib.Config):
    try:
        credentials = (__import__("os").environ["SLS_AK"], __import__("os").environ["SLS_SK"])
    except KeyError as error:
        raise SystemExit("set SLS_AK and SLS_SK in the environment (they are not part of the experiment definition)") from error
    log_client = load_sdk(config)
    return log_client(config.sls.endpoint, credentials[0], credentials[1])


def account_id(config: lib.Config, log_client) -> str:
    configured = config.sls.account_id
    if configured:
        return configured
    for project in log_client.list_project(size=100).get_projects():
        name = project["projectName"]
        if name.startswith("log-service-"):
            return name.split("-")[2]
    raise SystemExit("cannot derive the Aliyun account id; set SLS_ACCOUNT_ID")


def nodes(config: lib.Config) -> list[str]:
    return config.cluster.nodes()


# One logstore per record kind, with every field indexed (long/double for numbers, text for the rest) and doc_value
# enabled, so the stores are directly usable for filtering and SQL aggregation in the SLS console.
SCHEMAS: dict[str, dict[str, str]] = {
    "task": {
        "ts": "long",
        "type": "text",
        "experimentId": "text",
        "nodeId": "long",
        "queryId": "text",
        "pipelineId": "long",
        "taskId": "long",
        "enqueueNs": "long",
        "startNs": "long",
        "endNs": "long",
        "onlineNs": "long",
        "execNs": "long",
        "tuples": "long",
    },
    "pipeline": {
        "ts": "long",
        "type": "text",
        "experimentId": "text",
        "nodeId": "long",
        "queryId": "text",
        "pipelineId": "long",
        "operatorCount": "long",
        "operatorIds": "text",
        "isSink": "text",
        "truncated": "text",
    },
    "placement": {
        "ts": "long",
        "type": "text",
        "experimentId": "text",
        "queryId": "text",
        "phase": "text",
        "durationNs": "long",
        "opCount": "long",
        "nodeCount": "long",
        "tempNodeCount": "long",
        "gridSize": "long",
        "reruns": "long",
        "feasible": "text",
    },
    "payment": {
        "ts": "long",
        "type": "text",
        "experimentId": "text",
        "queryId": "text",
        "worker": "text",
        "operatorId": "long",
        "money": "double",
        "unitReward": "double",
        "allocatedCompute": "long",
        "nodeTotal": "double",
        "alphaReported": "double",
        "paymentMs": "double",
    },
    "node": {
        "ts": "long",
        "type": "text",
        "experimentId": "text",
        "nodeId": "long",
        "host": "text",
        "temporary": "text",
        "computeCapacity": "long",
        "memoryCapacity": "long",
        "alpha": "double",
    },
    "loss": {
        "ts": "long",
        "type": "text",
        "experimentId": "text",
        "nodeId": "long",
        "dropped": "long",
        "overwritten": "long",
    },
}


def logstore_of(config: lib.Config, kind: str) -> str:
    return f"{config.sls.logstore_prefix}-{kind}"


def group_name(config: lib.Config, node: str) -> str:
    return f"{config.sls.group_prefix}{node}"


def config_name(config: lib.Config, node: str, kind: str) -> str:
    return f"{config.sls.config_prefix}{kind}-{node}"


def with_retries(action, attempts: int = 4, delay: float = 3.0):
    """SLS calls can fail on transient DNS/network hiccups; retry before giving up."""
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            return action()
        except Exception as error:  # noqa: BLE001 - retried below
            last_error = error
            if attempt + 1 < attempts:
                time.sleep(delay)
    raise last_error  # type: ignore[misc]


def ensure_logstore(config: lib.Config, log_client, kind: str) -> None:
    from aliyun.log import IndexConfig, IndexKeyConfig, IndexLineConfig

    project = config.sls.project
    store = logstore_of(config, kind)

    try:
        log_client.create_logstore(project, store, ttl=config.sls.ttl, shard_count=1)
        lib.log(SCRIPT, f"created logstore {store}")
    except Exception as error:  # noqa: BLE001 - the logstore may already exist
        lib.log(SCRIPT, f"logstore {store} left as is ({str(error)[:90]})")

    keys = {
        name: IndexKeyConfig(index_type=kind_of_field, doc_value=True, case_sensitive=False)
        for name, kind_of_field in SCHEMAS[kind].items()
    }
    index = IndexConfig(
        line_config=IndexLineConfig([",", "\t", "\n", " ", ";", '"', ":", "{", "}", "[", "]", "="]),
        key_config_list=keys,
    )
    try:
        log_client.create_index(project, store, index)
        lib.log(SCRIPT, f"indexed {len(keys)} fields of {store}")
    except Exception as error:  # noqa: BLE001 - the index may already exist
        lib.log(SCRIPT, f"index of {store} left as is ({str(error)[:90]})")


def ensure_node(config: lib.Config, log_client, node: str, experiment_id: str) -> None:
    from aliyun.log.logtail_config_detail import JsonFileConfigDetail
    from aliyun.log.machine_group_detail import MachineGroupDetail

    project = config.sls.project
    group = group_name(config, node)
    group_detail = MachineGroupDetail(group_name=group, machine_type="userdefined", machine_list=[group])
    try:
        log_client.create_machine_group(project, group_detail)
        lib.log(SCRIPT, f"created machine group {group}")
    except Exception:  # noqa: BLE001 - already exists
        log_client.update_machine_group(project, group_detail)

    # One LogTail config per record kind: each kind's files go to that kind's own logstore.
    for kind in SCHEMAS:
        name = config_name(config, node, kind)
        detail = JsonFileConfigDetail(
            logstoreName=logstore_of(config, kind),
            configName=name,
            logPath=f"/var/log/nes-experiments/{node}/export",
            filePattern=f"{kind}.jsonl",
            maxDepth=1,
            topicFormat="none",
            tailExisted=True,
        )
        last_error: Exception | None = None
        for attempt in range(6):
            try:
                log_client.create_logtail_config(project, detail)
                last_error = None
                break
            except Exception as error:  # noqa: BLE001 - already exists or SLS is eventually consistent
                last_error = error
                try:
                    log_client.update_logtail_config(project, detail)
                    last_error = None
                    break
                except Exception as update_error:  # noqa: BLE001
                    last_error = update_error
                    time.sleep(2.0 + attempt)
        if last_error is not None:
            raise last_error

        applied = False
        for attempt in range(6):
            try:
                log_client.apply_config_to_machine_group(project, name, group)
                applied = True
                break
            except Exception as error:  # noqa: BLE001 - race after create
                if attempt == 5:
                    lib.log(SCRIPT, f"apply {name} left as is ({str(error)[:90]})")
                    break
                time.sleep(2.0 + attempt)
        if applied:
            lib.log(SCRIPT, f"applied {name}")
    lib.log(SCRIPT, f"configured {len(SCHEMAS)} configs for {group} (experiment {experiment_id})")


def setup(config: lib.Config, experiment_id: str, nodes: list[str]) -> None:
    log_client = client(config)
    for kind in SCHEMAS:
        with_retries(lambda kind=kind: ensure_logstore(config, log_client, kind))
    for node in nodes:
        with_retries(lambda node=node: ensure_node(config, log_client, node, experiment_id))
    lib.log(
        SCRIPT,
        f"SLS ready: project={config.sls.project} logstores="
        f"{[logstore_of(config, kind) for kind in SCHEMAS]} experiment={experiment_id}",
    )


def counts_by_type(records: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for record in records:
        counts[record.get("type", "?")] = counts.get(record.get("type", "?"), 0) + 1
    return counts


def count_for(config: lib.Config, log_client, kind: str, query: str, since: int) -> int:
    """Counts matching records with a field query (needs the index created by `setup`)."""
    from aliyun.log import GetLogsRequest

    response = log_client.get_logs(
        GetLogsRequest(
            config.sls.project,
            logstore_of(config, kind),
            since,
            int(time.time()) + 60,
            topic="",
            query=query,
            line=1000,
        )
    )
    return len(response.get_logs())


def verify(config: lib.Config, query_id: str | list[str], experiment_id: str, since: int, timeout: float = 180.0) -> dict:
    query_ids = [query_id] if isinstance(query_id, str) else list(query_id)
    multi = len(query_ids) > 1
    query_filter = f'experimentId: "{experiment_id}"' if multi else f'experimentId: "{experiment_id}" AND queryId: {query_ids[0]}' 
    """Polls SLS until every record kind and the run's query id show up, then reports what is there."""
    log_client = client(config)
    required = ("task", "pipeline", "placement", "payment", "node")
    deadline = time.monotonic() + timeout
    counts: dict[str, int] = {}
    query_id_records = 0
    while time.monotonic() < deadline:
        try:
            # Every kind goes to its own logstore; query-scoped kinds are filtered by experiment id and query id.
            counts = {
                kind: count_for(
                    config, log_client, kind, query_filter, since
                )
                for kind in ("task", "pipeline", "placement", "payment")
            }
            counts["node"] = count_for(config, log_client, "node", f'experimentId: "{experiment_id}"', since)
            counts["loss"] = count_for(config, log_client, "loss", f'experimentId: "{experiment_id}"', since)
            query_id_records = sum(counts[kind] for kind in ("task", "pipeline", "placement", "payment"))
        except Exception as error:  # noqa: BLE001 - transient network failures are retried until the timeout
            lib.log(SCRIPT, f"query failed, retrying: {str(error)[:140]}")
            time.sleep(5)
            continue
        if all(counts.values()) and query_id_records > 0:
            break
        time.sleep(5)

    result = {
        "experimentId": experiment_id,
        "records": sum(counts.values()),
        "counts": counts,
        "queryIdRecords": query_id_records,
        # `loss` has no records in a healthy run, so it is reported but not required.
        "ok": all(counts[kind] > 0 for kind in required) and query_id_records > 0,
    }
    lib.log(
        SCRIPT,
        f"SLS experiment {experiment_id} has {result['records']} records, "
        f"{result['queryIdRecords']} for {len(query_ids)} query/queries, types={counts}",
    )
    return result


def clean(config: lib.Config, nodes: list[str]) -> None:
    log_client = client(config)
    project = config.sls.project
    for node in nodes:
        try:
            log_client.delete_machine_group(project, group_name(config, node))
            lib.log(SCRIPT, f"deleted {group_name(config, node)}")
        except Exception as error:  # noqa: BLE001 - best effort
            lib.log(SCRIPT, f"could not delete group of {node}: {str(error)[:90]}")
        for kind in SCHEMAS:
            try:
                log_client.delete_logtail_config(project, config_name(config, node, kind))
            except Exception:  # noqa: BLE001 - best effort
                pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("setup", "verify", "clean"))
    parser.add_argument("--query-id", default="")
    parser.add_argument("--since", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args(argv)

    config = lib.load_config()
    if not config.sls.enabled:
        lib.log(SCRIPT, "SLS_ENABLED is not true, nothing to do")
        return 0

    if args.action == "setup":
        setup(config, lib.read_experiment_id(config), nodes(config))
        return 0
    if args.action == "clean":
        clean(config, nodes(config))
        return 0

    if not args.query_id:
        raise SystemExit("verify needs --query-id")
    result = verify(config, args.query_id, lib.read_experiment_id(config), args.since or int(time.time()) - 600, args.timeout)
    print(json.dumps(result, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
