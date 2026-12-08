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

"""Runs one experiment against a prepared environment and verifies the result.

The runner only exercises the system: it starts an MQTT subscriber for the graph's sink topics, submits the generated
query through `nes-cli`, publishes input messages at the configured rate, stops the query, and checks that
  - the sink actually received values,
  - the spool contains node/pipeline/task/placement/payment records,
  - the coordinator records and the worker records carry the same query id,
  - the temporary worker was paid and no record was dropped,
and writes `artifacts/report.json` plus the collected logs.

Usage:
    run.py [--duration SECONDS] [--rate MESSAGES_PER_SECOND]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml

import cluster as cluster_definition
import experiment_definition
import lib
import sls

SCRIPT = "run"
SUBSCRIBER = "nes-exp-subscriber"
PUBLISHER = "nes-exp-publisher"
CLI = "nes-exp-cli"
QUERY_ID_PATTERN = re.compile(r"^[a-z]+_[a-z]+_\d+$")
REPLAY = "nes-exp-replay"
REPLAY_NAMES: list[str] = []
SUBSCRIBER_NAMES: list[str] = []


def broker_name(config: lib.Config, index: int) -> str:
    return config.runtime.broker_container if config.runtime.broker_count == 1 else f"{config.runtime.broker_container}-{index}"


def broker_host(config: lib.Config, index: int) -> str:
    return config.runtime.broker_host if config.runtime.broker_count == 1 else f"{config.runtime.broker_host}-{index}"


def require_environment(config: lib.Config, cluster) -> None:
    names = [f"nes-exp-{worker.name}" for worker in cluster.workers] + [
        broker_name(config, index) for index in range(config.runtime.broker_count)
    ]
    missing = [name for name in names if lib.container_state(name) != "running"]
    if missing:
        raise SystemExit(f"environment is not up (missing {missing}); run env.py up first")


def start_subscriber(config: lib.Config, topics: list[str] | None = None) -> None:
    """Starts one subscriber per broker, with the sink topics that belong to that broker."""
    global SUBSCRIBER_NAMES
    SUBSCRIBER_NAMES = []
    groups: dict[int, list[str]] = {index: [] for index in range(config.runtime.broker_count)}
    for worker in config.cluster.workers:
        for sink in worker.sinks:
            if sink.broker and sink.broker != "{broker}":
                index = int(sink.broker.rsplit("-", 1)[-1])
            else:
                index = 0
            groups.setdefault(index, []).append(sink.config["topic"])
    for index, group in groups.items():
        if not group:
            continue
        name = SUBSCRIBER if config.runtime.broker_count == 1 else f"{SUBSCRIBER}-{index}"
        SUBSCRIBER_NAMES.append(name)
        lib.remove_container(name)
        arguments = ["run", "-d", "--name", name, "--network", config.runtime.network, "eclipse-mosquitto:2"]
        arguments += ["mosquitto_sub", "-h", broker_host(config, index)]
        for topic in group:
            arguments += ["-t", topic]
        arguments.append("-v")
        lib.docker(*arguments, capture=True)
        lib.log(SCRIPT, f"subscribed to {len(group)} topics on {broker_host(config, index)}")


def _replay_chargers(config: lib.Config) -> list[str]:
    return sorted(worker.name for worker in config.cluster.workers if worker.name.startswith("charger-"))


def start_replay(config: lib.Config, data: str, speed: float, max_events: int, qos: int = 1, shards: int = 1) -> None:
    """Starts one publisher per charger shard so the broker is fed by several clients in parallel."""
    global REPLAY_NAMES
    REPLAY_NAMES = []
    chargers = _replay_chargers(config)
    shards = max(config.runtime.broker_count, min(shards or config.runtime.broker_count, len(chargers)))
    groups = [chargers[index::shards] for index in range(shards)]
    for index, group in enumerate(groups):
        group_broker = broker_name(config, chargers.index(group[0]) % config.runtime.broker_count)
        name = REPLAY if shards == 1 else f"{REPLAY}-{index}"
        REPLAY_NAMES.append(name)
        lib.remove_container(name)
        lib.docker(
            "run", "-d", "--name", name, "--network", config.runtime.network,
            "-v", f"{data}:/data:ro",
            "nes-exp-replay:local", "--data", "/data", "--broker", broker_host(config, chargers.index(group[0]) % config.runtime.broker_count),
            "--speed", str(speed), "--max-events", str(max_events), "--qos", str(qos),
            "--chargers", ",".join(group), capture=True,
        )
    lib.log(SCRIPT, f"replaying {data} at {speed:g}x with {shards} shard(s) (max events: {max_events or 'all'})")


def start_publisher(config: lib.Config, rate: float, topics: list[str]) -> None:
    lib.remove_container(PUBLISHER)
    interval = 1.0 / rate if rate > 0 else 1.0
    publishes = "; ".join(
        f"mosquitto_pub -h {config.runtime.broker_host} -t {topic} -m {config.workload.publish_value} -q 1"
        for topic in topics
    )
    script = f"while true; do {publishes}; sleep {interval:.3f}; done"
    lib.docker(
        "run",
        "-d",
        "--name",
        PUBLISHER,
        "--network",
        config.runtime.network,
        "eclipse-mosquitto:2",
        "sh",
        "-c",
        script,
        capture=True,
    )
    lib.log(SCRIPT, f"publishing {rate:g} msg/s to {', '.join(topics)}")


def cli_home(config: lib.Config) -> str:
    """The CLI stores the submitted query's id under $HOME/.local/state; keep it so `stop` can find it."""
    home = config.artifacts_dir / "cli-home"
    home.mkdir(parents=True, exist_ok=True)
    return str(home)


def _submit_one(config: lib.Config, topology_path: Path, experiment_id: str) -> tuple[list[str], str]:
    lib.remove_container(CLI)
    result = lib.docker(
        "run",
        "--name",
        CLI,
        "--network",
        config.runtime.network,
        "-u",
        f"{config.uid}:{config.gid}",
        "-e",
        f"HOME={cli_home(config)}",
        "-v",
        f"{cli_home(config)}:{cli_home(config)}",
        "-e",
        f"ALIYUN_LOGTAIL_USER_ID={config.sls.account_id}",
        "-e",
        f"ALIYUN_LOGTAIL_USER_DEFINED_ID={config.coordinator.logtail_user_defined_id}",
        "-e",
        f"ALIYUN_LOGTAIL_CONFIG=/etc/ilogtail/conf/{config.sls.region}-internet/ilogtail_config.json",
        "-e",
        "LOGTAIL_FLUSH_SECONDS=15",
        "-e",
        f"EXPERIMENT_ID={experiment_id}",
        "-e",
        f"NODE_ID={config.coordinator.node_id}",
        "-w",
        "/tmp",
        "-v",
        f"{topology_path}:/gen/topology.yaml:ro",
        "-v",
        f"{config.spool_dir / 'coordinator'}:/var/log/nes-experiments/coordinator",
        "--entrypoint",
        "/opt/nes/bin/worker-entrypoint.sh",
        config.runtime.runtime_image,
        "/opt/nes/bin/nes-cli",
        "-t",
        "/gen/topology.yaml",
        "start",
        capture=True,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    if result.returncode != 0:
        raise SystemExit(f"nes-cli start failed (exit {result.returncode}):\n{output[-4000:]}")
    query_ids = []
    for line in output.splitlines():
        candidate = line.strip()
        if QUERY_ID_PATTERN.match(candidate) and candidate not in query_ids:
            query_ids.append(candidate)
    if not query_ids:
        raise SystemExit(f"could not read any query id from nes-cli:\n{output[-2000:]}")
    return query_ids, output


def submit_query(config: lib.Config, batch_size: int = 0, batch_delay: float = 0.5) -> tuple[list[str], str]:
    experiment_id = lib.read_experiment_id(config)
    if batch_size <= 0:
        query_ids, output = _submit_one(config, config.topology_file, experiment_id)
        lib.log(SCRIPT, f"{len(query_ids)} queries started")
        return query_ids, output

    topology = yaml.safe_load(config.topology_file.read_text(encoding="utf-8"))
    queries = topology.get("query") or []
    if isinstance(queries, str):
        queries = [queries]
    ids: list[str] = []
    outputs: list[str] = []
    for index in range(0, len(queries), batch_size):
        topology["query"] = queries[index : index + batch_size]
        path = config.artifacts_dir / f"topology-batch-{index // batch_size:04d}.yaml"
        path.write_text(yaml.safe_dump(topology, sort_keys=False), encoding="utf-8")
        batch_ids, output = _submit_one(config, path, experiment_id)
        ids.extend(batch_ids)
        outputs.append(output)
        lib.log(SCRIPT, f"batch {index // batch_size}: {len(batch_ids)} queries ({len(ids)}/{len(queries)})")
        if index + batch_size < len(queries):
            time.sleep(batch_delay)
    return ids, "\n".join(outputs)


def stop_query(config: lib.Config, query_id: str) -> None:
    # The stop invocation must not touch the experiment spool (it would create another node record there).
    scratch = tempfile.mkdtemp(prefix="nes-exp-stop-")
    lib.docker(
        "run",
        "--rm",
        "--network",
        config.runtime.network,
        "-u",
        f"{config.uid}:{config.gid}",
        "-e",
        "HOME=/tmp",
        "-w",
        "/tmp",
        "--entrypoint",
        "/opt/nes/bin/nes-cli",
        "-e",
        f"HOME={cli_home(config)}",
        "-v",
        f"{cli_home(config)}:{cli_home(config)}",
        "-v",
        f"{config.topology_file}:/gen/topology.yaml:ro",
        "-v",
        f"{scratch}:/var/log/nes-experiments",
        config.runtime.runtime_image,
        "-t",
        "/gen/topology.yaml",
        "stop",
        query_id,
        check=False,
    )
    shutil.rmtree(scratch, ignore_errors=True)


def collect_logs(config: lib.Config, query_output: str, cluster) -> dict[str, str]:
    logs = {"cli": query_output}
    for name in (*SUBSCRIBER_NAMES, PUBLISHER, *REPLAY_NAMES):
        result = lib.docker("logs", name, check=False, capture=True)
        logs[name] = (result.stdout or "") + (result.stderr or "")
        lib.remove_container(name)
    for worker in cluster.workers:
        result = lib.docker("logs", f"nes-exp-{worker.name}", check=False, capture=True)
        logs[worker.name] = (result.stdout or "") + (result.stderr or "")
    return logs


def wait_with_health(config: lib.Config, duration: float, cluster) -> None:
    """Sleeps for the run, but fails immediately if a worker or broker dies."""
    deadline = time.monotonic() + duration
    watched = [f"nes-exp-{worker.name}" for worker in cluster.workers]
    watched += [broker_name(config, index) for index in range(config.runtime.broker_count)]
    while time.monotonic() < deadline:
        for name in watched:
            failure = lib.container_failure(name)
            if failure:
                raise SystemExit(f"container died during run:\n{failure}")
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))


def rolling_sink_hashes(subscriber_log: str, topics: list[str]) -> dict:
    """Per-topic chained SHA-256 over received sink payloads, plus a global chain."""
    per_topic = {topic: "0" * 64 for topic in topics}
    global_hash = "0" * 64
    counts = {topic: 0 for topic in topics}
    for line in subscriber_log.splitlines():
        topic = next((candidate for candidate in topics if line.startswith(candidate + " ")), None)
        if topic is None:
            continue
        payload = line[len(topic):].strip()
        if not payload or payload == "(null)":
            continue
        per_topic[topic] = hashlib.sha256((per_topic[topic] + payload).encode()).hexdigest()
        global_hash = hashlib.sha256((global_hash + payload).encode()).hexdigest()
        counts[topic] += 1
    return {"perTopic": per_topic, "global": global_hash, "counts": counts}


def count_sink_messages(subscriber_log: str, topics: list[str]) -> int:
    """Counts non-empty payloads; the CSV sink also emits an empty marker message."""
    count = 0
    for line in subscriber_log.splitlines():
        topic = next((candidate for candidate in topics if line.startswith(candidate + " ")), None)
        if topic is None:
            continue
        payload = line[len(topic):].strip()
        if payload and payload != "(null)":
            count += 1
    return count


def summarize(config: lib.Config) -> dict:
    """Runs the repository summarizer on the spool (stdlib only, so the host python is enough)."""
    script = config.repo / "scripts" / "experiments" / "summarize_spool.py"
    if not script.is_file():
        lib.log(SCRIPT, f"summarizer not found at {script}, skipping the summary")
        return {}
    target = config.artifacts_dir / "summary.json"
    lib.run([sys.executable, str(script), "--spool", str(config.spool_dir), "--format", "json", "--out", str(target)], check=False)
    return json.loads(target.read_text(encoding="utf-8")) if target.is_file() else {}


def spool_counts(config: lib.Config) -> dict[str, int]:
    counts: dict[str, int] = {}
    for path in sorted(config.spool_dir.glob("*/*.jsonl")):
        with path.open(encoding="utf-8") as stream:
            counts[f"{path.parent.name}/{path.stem}"] = sum(1 for line in stream if line.strip())
    return counts


def paid_temporary_workers(summary: dict) -> set[str]:
    """Workers that were actually allocated compute; a zero-allocation payment row is a record, not a payment."""
    return {
        entry["worker"]
        for entry in summary.get("payments", {}).values() or []
        if entry.get("allocated_compute", 0) > 0
    }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def input_record(config: lib.Config) -> list[dict]:
    """Records the three input files by path/hash (decision A: no copies)."""
    root = config.exp_root
    paths = [root / "experiment" / name for name in ("topology.yaml", "specs.yaml", "queries.yaml")]
    result = []
    for path in paths:
        result.append(
            {
                "path": str(path),
                "sha256": _sha256(path) if path.is_file() else "",
                "present": path.is_file(),
                "size": path.stat().st_size if path.is_file() else 0,
            }
        )
    commit = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True, check=False
    ).stdout.strip()
    dirty = bool(
        subprocess.run(["git", "-C", str(root), "status", "--porcelain"], capture_output=True, text=True, check=False).stdout.strip()
    )
    generated = config.generated_dir / "topology.yaml"
    return {
        "gitCommit": commit,
        "gitDirty": dirty,
        "files": result,
        "generatedTopology": {"path": str(generated), "sha256": _sha256(generated) if generated.is_file() else ""},
    }


def sink_messages_by_topic(subscriber_log: str, topics: list[str]) -> dict[str, int]:
    counts = {topic: 0 for topic in topics}
    for line in subscriber_log.splitlines():
        topic = next((candidate for candidate in topics if line.startswith(candidate + " ")), None)
        if topic is None:
            continue
        payload = line[len(topic):].strip()
        if payload and payload != "(null)":
            counts[topic] += 1
    return counts


def write_manifest(config: lib.Config, experiment_id: str, query_ids: list[str], sink_counts: dict[str, int]) -> dict:
    meta = list(config.queries_meta)
    queries = []
    for index, query_id in enumerate(query_ids):
        entry = dict(meta[index]) if index < len(meta) else {}
        sink_topic = entry.get("sink_topic", "")
        queries.append(
            {
                "queryId": query_id,
                "template": entry.get("template", ""),
                "instance": entry.get("instance", index),
                "sources": entry.get("sources", []),
                "sourceNames": entry.get("source_names", []),
                "sinkTopic": sink_topic,
                "sinkMessages": sink_counts.get(sink_topic, 0),
                "sql": (entry.get("sql") or "").strip(),
            }
        )
    manifest = {"experimentId": experiment_id, "inputs": input_record(config), "queries": queries}
    path = config.artifacts_dir / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def per_query_stats(summary: dict, query_ids: list[str], manifest: dict) -> list[dict]:
    entries = {entry["queryId"]: entry for entry in manifest.get("queries", [])}
    stats = []
    for query_id in query_ids:
        tasks = [value for value in (summary.get("tasks") or {}).values() if value.get("query") == query_id]
        pipelines = [value for value in (summary.get("pipelines") or {}).values() if value.get("query") == query_id]
        placements = [value for value in (summary.get("placement") or {}).values() if value.get("query") == query_id]
        payments = [value for value in (summary.get("payments") or {}).values() if value.get("query") == query_id]
        stats.append(
            {
                "queryId": query_id,
                "template": entries.get(query_id, {}).get("template"),
                "instance": entries.get(query_id, {}).get("instance"),
                "taskRecords": len(tasks),
                "taskCount": sum(value.get("tasks", 0) for value in tasks),
                "tuples": sum(value.get("tuples", 0) for value in tasks),
                "pipelines": len(pipelines),
                "placements": len(placements),
                "payments": len(payments),
                "sinkTopic": entries.get(query_id, {}).get("sinkTopic"),
                "sinkMessages": entries.get(query_id, {}).get("sinkMessages", 0),
            }
        )
    return stats


def verify(config: lib.Config, query_ids: list[str], sink_messages: int, summary: dict, counts: dict[str, int], cluster) -> list[dict]:
    def check(name: str, ok: bool, detail: str) -> dict:
        return {"name": name, "ok": bool(ok), "detail": detail}

    total = lambda prefix: sum(value for key, value in counts.items() if key.endswith(prefix))  # noqa: E731
    tasks = total("/task")
    pipelines = total("/pipeline")
    placements = total("/placement")
    payments = total("/payment")
    nodes = total("/node")

    expected_nodes = len(cluster.workers) + 1  # + coordinator
    temporary_workers = {f"{worker.name}:8080" for worker in cluster.workers if worker.node_kind == "TEMPORARY"}

    task_queries = {entry["query"] for entry in summary.get("tasks", {}).values() or []}
    placement_queries = {entry["query"] for entry in summary.get("placement", {}).values() or []}
    missing = [query_id for query_id in query_ids if query_id not in task_queries or query_id not in placement_queries]
    paid_workers = paid_temporary_workers(summary)
    losses = sum(entry.get("dropped", 0) for entry in summary.get("losses", {}).values() or [])

    return [
        check("sink-received-values", sink_messages > 0, f"{sink_messages} non-empty MQTT messages on the sink topic"),
        check("spool-task-records", tasks > 0, f"{tasks} task records"),
        check("spool-pipeline-records", pipelines > 0, f"{pipelines} pipeline records"),
        check("spool-placement-records", placements > 0, f"{placements} placement phase records"),
        check("spool-payment-records", payments > 0, f"{payments} payment records"),
        check("spool-node-records", nodes >= expected_nodes, f"{nodes} node records ({len(cluster.workers)} workers + coordinator)"),
        check("query-id-joins", not missing, f"{len(query_ids)} queries, missing={missing}"),
        check(
            "temporary-worker-paid",
            bool(paid_workers & temporary_workers),
            f"paid workers={sorted(paid_workers)} temporary={sorted(temporary_workers)}",
        ),
        check("no-dropped-records", losses == 0, f"{losses} dropped records"),
    ]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def startup_parameters(config: lib.Config, duration: float, replay_speed: float, oversample_ms: int, broker_count: int) -> dict:
    topology = {}
    queries = {}
    topo_path = config.exp_root / "experiment" / "topology.yaml"
    query_path = config.exp_root / "experiment" / "queries.yaml"
    if topo_path.is_file():
        topology = yaml.safe_load(topo_path.read_text(encoding="utf-8")) or {}
    if query_path.is_file():
        queries = yaml.safe_load(query_path.read_text(encoding="utf-8")) or {}
    return {
        "stations": topology.get("stations"),
        "cars_per_station": topology.get("cars_per_station"),
        "edge_nodes": topology.get("edge_nodes"),
        "cloud_nodes": topology.get("cloud_nodes"),
        "sink_cloud": topology.get("sink_cloud"),
        "queryGroups": queries.get("groups", []),
        "durationSeconds": duration,
        "replaySpeed": replay_speed,
        "oversampleMs": oversample_ms,
        "brokerCount": broker_count,
        "slsEnabled": config.sls.enabled,
    }


def audit_containers(config: lib.Config, cluster) -> list[dict]:
    """Reports worker/broker containers and why they exited."""
    allowed = {f"nes-exp-{worker.name}" for worker in cluster.workers}
    allowed |= {broker_name(config, index) for index in range(config.runtime.broker_count)}
    names = [
        name
        for name in lib.docker("ps", "-a", "--filter", "name=nes-exp-", "--format", "{{.Names}}", capture=True).stdout.split()
        if name in allowed
    ]
    result = []
    for name in names:
        raw = lib.docker("inspect", name, capture=True, check=False)
        if raw.returncode != 0:
            continue
        try:
            state = json.loads(raw.stdout)[0]["State"]
        except Exception:
            continue
        entry = {
            "name": name,
            "status": state.get("Status"),
            "exitCode": state.get("ExitCode"),
            "oomKilled": bool(state.get("OOMKilled")),
            "error": state.get("Error") or None,
            "startedAt": state.get("StartedAt"),
            "finishedAt": state.get("FinishedAt"),
        }
        if entry["status"] != "running" or entry["oomKilled"] or entry["exitCode"] not in (0, None):
            tail = lib.docker("logs", "--tail", "20", name, capture=True, check=False)
            entry["lastLogs"] = ((tail.stdout or "") + (tail.stderr or ""))[-2000:]
        result.append(entry)
    return result


def append_run_history(config: lib.Config, record: dict) -> int:
    path = config.exp_root / "run_history.jsonl"
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, separators=(",", ":")) + "\n")
    with path.open(encoding="utf-8") as stream:
        return sum(1 for line in stream if line.strip())


def run(config: lib.Config, duration: float, rate: float, replay_data: str | None = None, replay_speed: float = 600.0, replay_max_events: int = 0, replay_qos: int = 1, replay_shards: int = 1, batch_size: int = 0, batch_delay: float = 0.5, oversample_ms: int = 0) -> dict:
    cluster = config.cluster
    require_environment(config, cluster)
    lib.ensure_directories(config)
    (config.spool_dir / "coordinator").mkdir(parents=True, exist_ok=True)

    experiment_id = lib.read_experiment_id(config)
    started_at = int(time.time()) - 600
    started_iso = now_iso()
    params = startup_parameters(config, duration, replay_speed, oversample_ms, config.runtime.broker_count)
    run_id = started_iso
    run_count = append_run_history(config, {"runId": run_id, "startedAt": started_iso, **params})
    failure: BaseException | None = None
    input_topics = cluster.input_topics()
    output_topics = cluster.output_topics()
    start_subscriber(config, output_topics)
    query_ids, query_output = submit_query(config, batch_size, batch_delay)
    if replay_data:
        start_replay(
            config,
            replay_data,
            replay_speed,
            replay_max_events,
            replay_qos,
            replay_shards or config.runtime.broker_count,
        )
    else:
        start_publisher(config, rate, input_topics)

    lib.log(SCRIPT, f"running for {duration:g}s")
    try:
        wait_with_health(config, duration, cluster)
    except BaseException as error:
        failure = error
        lib.log(SCRIPT, f"run interrupted by container failure: {error}")

    for query_id in query_ids:
        stop_query(config, query_id)
    time.sleep(6.0)

    sls_result = {"enabled": config.sls.enabled, "ok": None, "records": 0, "counts": {}, "queryIdRecords": 0}
    if config.sls.enabled:
        sls_result = sls.verify(config, query_ids, experiment_id, started_at)
        sls_result["enabled"] = True

    containers = audit_containers(config, cluster)
    checks = []
    if config.sls.enabled:
        checks.append(
            {
                "name": "sls-logs-present",
                "ok": bool(sls_result.get("ok")),
                "detail": f"{sls_result.get('records', 0)} records in SLS, {sls_result.get('queryIdRecords', 0)} for this query, types={sls_result.get('counts', {})}",
            }
        )
    crashed = [entry for entry in containers if entry["oomKilled"] or entry["status"] != "running"]
    checks.append(
        {
            "name": "containers-healthy",
            "ok": not crashed,
            "detail": f"{len(containers)} containers, crashed/OOM={[entry['name'] for entry in crashed]}",
        }
    )

    report = {
        "experimentId": experiment_id,
        "runId": run_id,
        "runCount": run_count,
        "startedAt": started_iso,
        "finishedAt": now_iso(),
        "durationSeconds": duration,
        "startupParameters": params,
        "sls": sls_result,
        "containers": containers,
        "checks": checks,
        "ok": all(entry["ok"] for entry in checks) and failure is None,
    }
    if failure is not None:
        report["failure"] = str(failure)

    # Remove auxiliary containers only; workers/brokers are audited above and cleaned by start.py.
    for name in (*SUBSCRIBER_NAMES, PUBLISHER, *REPLAY_NAMES):
        lib.remove_container(name)

    report_file = config.artifacts_dir / "report.json"
    report_file.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print()
    for entry in checks:
        print(f"  {'PASS' if entry['ok'] else 'FAIL'}  {entry['name']:28s} {entry['detail']}")
    print(f"\nreport: {report_file}")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--duration", type=float, help="seconds to run the query (default: Workload.duration_seconds)")
    parser.add_argument("--rate", type=float, help="messages per second (default: Workload.publish_rate)")
    parser.add_argument("--nes-repo", help="path to the NES checkout (for the spool summarizer)")
    parser.add_argument("--experiment", action="store_true", help="use experiment/topology.yaml")
    parser.add_argument("--replay-data", help="prepared ACN directory to replay instead of the synthetic publisher")
    parser.add_argument("--replay-speed", type=float, default=600.0)
    parser.add_argument("--replay-max-events", type=int, default=0)
    parser.add_argument("--replay-qos", type=int, default=1, choices=(0, 1))
    parser.add_argument("--replay-shards", type=int, default=0)
    parser.add_argument("--query-batch-size", type=int, default=0)
    parser.add_argument("--query-batch-delay", type=float, default=0.5)
    args = parser.parse_args(argv)

    experiment = experiment_definition.build_experiment() if args.experiment else None
    config = lib.load_config(args.nes_repo, experiment=experiment)
    duration = args.duration if args.duration is not None else config.workload.duration_seconds
    rate = args.rate if args.rate is not None else config.workload.publish_rate

    report = run(config, duration, rate, args.replay_data, args.replay_speed, args.replay_max_events, args.replay_qos, args.replay_shards, args.query_batch_size, args.query_batch_delay)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
