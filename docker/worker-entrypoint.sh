#!/usr/bin/env bash
# Starts the logging pipeline next to the worker process:
#   1. experiment-tagger.py copies the node's spool into <node>/export/ with an `experimentId` field on every record;
#   2. the LogTail agent (baked into the worker image) collects that export directory and ships it to SLS.
#
# The tagger only runs when EXPERIMENT_ID and NODE_ID are set. The agent needs the account id
# (ALIYUN_LOGTAIL_USER_ID); its machine group and config are created by `env.py up` and matched by
# ALIYUN_LOGTAIL_USER_DEFINED_ID.
set -euo pipefail

# A broken inter-node TCP channel can raise SIGPIPE in the worker; let the
# worker see EPIPE and handle it instead of exiting with status 141.
trap '' PIPE

SPOOL_ROOT=/var/log/nes-experiments
tagger_pid=""

if [ -n "${EXPERIMENT_ID:-}" ] && [ -n "${NODE_ID:-}" ]; then
    export_dir="${SPOOL_ROOT}/${NODE_ID}/export"
    mkdir -p "${export_dir}"
    python3 /opt/nes/bin/experiment-tagger.py \
        --source "${SPOOL_ROOT}/${NODE_ID}" \
        --target "${export_dir}" \
        --experiment-id "${EXPERIMENT_ID}" &
    tagger_pid=$!
fi

if [ -n "${ALIYUN_LOGTAIL_USER_ID:-}" ] && [ -n "${ALIYUN_LOGTAIL_USER_DEFINED_ID:-}" ]; then
    mkdir -p /usr/local/ilogtail/1.8.7 /etc/ilogtail
    cp "${ALIYUN_LOGTAIL_CONFIG:-/etc/ilogtail/conf/cn-chengdu-internet/ilogtail_config.json}" /usr/local/ilogtail/ilogtail_config.json
    printf '%s' "${ALIYUN_LOGTAIL_USER_DEFINED_ID}" > /etc/ilogtail/user_defined_id
    /etc/init.d/ilogtaild start || echo "logtail: start failed, continuing without the agent" >&2
fi

"$@" &
worker_pid=$!

shutdown() {
    [ -n "${worker_pid:-}" ] && kill -TERM "${worker_pid}" 2>/dev/null || true
}
trap shutdown TERM INT

status=0
wait "${worker_pid}" || status=$?

# Keep the tagger and the agent running for a moment so the last records are tagged and shipped.
if [ -n "${ALIYUN_LOGTAIL_USER_ID:-}" ]; then
    sleep "${LOGTAIL_FLUSH_SECONDS:-8}"
fi
if [ -n "${tagger_pid}" ]; then
    kill -TERM "${tagger_pid}" 2>/dev/null || true
    sleep 1
fi
if [ -n "${ALIYUN_LOGTAIL_USER_ID:-}" ]; then
    /etc/init.d/ilogtaild stop >/dev/null 2>&1 || true
fi

exit "${status}"
