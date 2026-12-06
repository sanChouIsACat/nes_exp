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

"""Copies the node's JSONL spool into an export directory, adding the experiment id as a regular field.

LogTail 1.8.7 only lets a file input map its path to `__topic__` (or its tags), and the SLS API silently drops a
`const` field. To get a dedicated, indexable `experimentId` on every record, the container rewrites each line into
`<node>/export/` with the field prepended; the LogTail config collects that directory.

Usage:
    experiment-tagger.py --source /var/log/nes-experiments/worker-1 \
                         --target /var/log/nes-experiments/worker-1/export \
                         --experiment-id exp-20261125-053632
"""

from __future__ import annotations

import argparse
import json
import pathlib
import signal
import sys
import time


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", required=True, help="directory with the node's *.jsonl files")
    parser.add_argument("--target", required=True, help="directory the tagged copies are written to")
    parser.add_argument("--experiment-id", required=True)
    parser.add_argument("--interval", type=float, default=0.5, help="seconds between polls")
    args = parser.parse_args(argv)

    source = pathlib.Path(args.source)
    target = pathlib.Path(args.target)
    target.mkdir(parents=True, exist_ok=True)
    prefix = b'{"experimentId":"' + args.experiment_id.encode() + b'",'

    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    offsets: dict[pathlib.Path, int] = {}

    def drain() -> None:
        for path in sorted(source.glob("*.jsonl")):
            try:
                with path.open("rb") as stream:
                    stream.seek(offsets.get(path, 0))
                    chunk = stream.read()
                    offsets[path] = stream.tell()
            except FileNotFoundError:
                continue
            if not chunk:
                continue
            with (target / path.name).open("ab") as stream:
                for line in chunk.splitlines():
                    line = line.strip()
                    if not line.startswith(b"{"):
                        continue
                    stream.write(prefix + line[1:] + b"\n")
                stream.flush()

    while running:
        drain()
        time.sleep(args.interval)
    drain()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
