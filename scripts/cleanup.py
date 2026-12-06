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

"""Tears the experiment environment down: containers, compose stack, network, optionally the generated files.

Usage:
    cleanup.py                  # stop everything, keep generated/ and artifacts/
    cleanup.py --all            # also delete generated/ and artifacts/ (spool, logs, report)
    cleanup.py --spool-only     # only delete the collected spool
"""

from __future__ import annotations

import argparse
import shutil
import sys

import lib

SCRIPT = "cleanup"


def remove_aux_containers() -> None:
    for name in lib.AUX_CONTAINERS:
        lib.remove_container(name)


def remove_stack(config: lib.Config) -> None:
    if config.compose_env_file.is_file():
        lib.compose(config, "down", "-v", "--remove-orphans", check=False)
    else:
        lib.log(SCRIPT, "no generated compose env, skipping docker compose down")
    lib.docker("network", "rm", config.runtime.network, check=False, capture=True)


def down(config: lib.Config, remove_all: bool = False) -> None:
    lib.log(SCRIPT, "removing containers and network")
    remove_aux_containers()
    remove_stack(config)
    if remove_all:
        lib.log(SCRIPT, "removing generated/ and artifacts/")
        shutil.rmtree(config.generated_dir, ignore_errors=True)
        shutil.rmtree(config.artifacts_dir, ignore_errors=True)
    lib.log(SCRIPT, "done")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--all", action="store_true", help="also remove generated/ and artifacts/")
    parser.add_argument("--spool-only", action="store_true", help="only remove the spool directory")
    args = parser.parse_args(argv)

    config = lib.load_config()
    if args.spool_only:
        shutil.rmtree(config.spool_dir, ignore_errors=True)
        lib.log(SCRIPT, f"removed {config.spool_dir}")
        return 0

    down(config, remove_all=args.all)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
