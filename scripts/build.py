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

"""Builds the NES binaries from the checkout in `Runtime.nes_repo` (override with `--nes-repo`) and packs them into
the runtime image.

Two stages, each usable on its own:
  1. compile  - `cmake --build` inside the development image (incremental when the build directory exists);
  2. image    - stage the binaries into `generated/image/` and `docker build` them on top of the development image,
                adding `iproute2` so the workers can shape their own egress with `tc`.

Usage:
    build.py                 # compile + image + verify
    build.py --skip-compile  # only rebuild the image from the existing binaries
    build.py --skip-image    # only compile
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

import lib

SCRIPT = "build"
BINARIES = {
    "nes-single-node-worker": Path("nes-single-node-worker/nes-single-node-worker"),
    "nes-cli": Path("nes-frontend/apps/nes-cli"),
}

DOCKERFILE = """\
FROM {logtail_image} AS logtail
FROM {dev_image}
USER root
ARG APT_MIRROR=
RUN if [ -n "$APT_MIRROR" ]; then \\
        for file in /etc/apt/sources.list /etc/apt/sources.list.d/*; do \\
            [ -f "$file" ] && sed -i "s|http://archive.ubuntu.com/ubuntu|$APT_MIRROR|g; s|http://security.ubuntu.com/ubuntu|$APT_MIRROR|g" "$file"; \\
        done; \\
    fi; \\
    apt-get update && apt-get install -y --no-install-recommends iproute2 && rm -rf /var/lib/apt/lists/*
COPY --from=logtail /usr/local/ilogtail /usr/local/ilogtail
COPY --from=logtail /etc/ilogtail /etc/ilogtail
COPY --from=logtail /etc/init.d/ilogtaild /etc/init.d/ilogtaild
RUN mkdir -p /usr/local/ilogtail/1.8.7 \
    && chmod -R a+rwX /usr/local/ilogtail /etc/ilogtail \
    && chmod +x /etc/init.d/ilogtaild
COPY bin/ /opt/nes/bin/
RUN chmod +x /opt/nes/bin/*
"""


def compile_binaries(config: lib.Config, jobs: int) -> None:
    build_directory = config.repo / config.build_dir
    if not (build_directory / "CMakeCache.txt").exists():
        lib.log(SCRIPT, f"configuring {build_directory}")
        lib.run(
            [
                "docker",
                "run",
                "--rm",
                "-u",
                f"{config.uid}:{config.gid}",
                "-e",
                "HOME=/tmp",
                "-v",
                f"{config.repo}:{config.repo}",
                "-v",
                "nes-ccache:/ccache",
                "-e",
                "CCACHE_DIR=/ccache",
                "-e",
                "CCACHE_MAXSIZE=20G",
                "-w",
                str(config.repo),
                config.runtime.dev_image,
                "bash",
                "-lc",
                f"cmake -S . -B {config.build_dir} -G Ninja -DCMAKE_BUILD_TYPE=Debug -DNES_ENABLES_TESTS=ON",
            ]
        )

    lib.log(SCRIPT, "compiling nes-single-node-worker and nes-cli")
    lib.run(
        [
            "docker",
            "run",
            "--rm",
            "-u",
            f"{config.uid}:{config.gid}",
            "-e",
            "HOME=/tmp",
            "-v",
            f"{config.repo}:{config.repo}",
            "-v",
            "nes-ccache:/ccache",
            "-e",
            "CCACHE_DIR=/ccache",
            "-e",
            "CCACHE_MAXSIZE=20G",
            "-w",
            str(config.repo),
            config.runtime.dev_image,
            "bash",
            "-lc",
            f"cmake --build {config.build_dir} -j {jobs} --target nes-single-node-worker nes-cli",
        ]
    )

    missing = [name for name, path in BINARIES.items() if not (build_directory / path).is_file()]
    if missing:
        raise SystemExit(f"missing binaries after the build: {missing}")


def stage_image_context(config: lib.Config) -> Path:
    build_directory = config.repo / config.build_dir
    context = config.generated_dir / "image"
    shutil.rmtree(context, ignore_errors=True)
    (context / "bin").mkdir(parents=True)

    for name, relative in BINARIES.items():
        shutil.copy2(build_directory / relative, context / "bin" / name)
        lib.log(SCRIPT, f"staged {name} ({(context / 'bin' / name).stat().st_size // (1024 * 1024)} MiB)")

    for name in ("worker-entrypoint.sh", "experiment-tagger.py"):
        shutil.copy2(config.exp_root / "docker" / name, context / "bin" / name)
        (context / "bin" / name).chmod(0o755)

    dockerfile = DOCKERFILE.format(dev_image=config.runtime.dev_image, logtail_image=config.runtime.logtail_image)
    (context / "Dockerfile").write_text(dockerfile, encoding="utf-8")
    return context


def image_build_arguments(config: lib.Config, context: Path) -> list[str]:
    arguments = ["build", "-t", config.runtime.runtime_image, "-f", str(context / "Dockerfile")]
    if config.runtime.apt_mirror:
        arguments += ["--build-arg", f"APT_MIRROR={config.runtime.apt_mirror}"]
    for name in ("http_proxy", "https_proxy", "no_proxy"):
        if value := __import__("os").environ.get(name):
            arguments += ["--build-arg", f"{name}={value}"]
    arguments.append(str(context))
    return arguments


def build_image(config: lib.Config) -> None:
    context = stage_image_context(config)
    lib.log(SCRIPT, f"building {config.runtime.runtime_image}")
    lib.docker(*image_build_arguments(config, context))


def verify_image(config: lib.Config) -> None:
    result = lib.docker(
        "run",
        "--rm",
        config.runtime.runtime_image,
        "/opt/nes/bin/nes-cli",
        "--version",
        capture=True,
    )
    version = (result.stdout or "").strip().splitlines()[-1] if result.stdout else ""
    lib.log(SCRIPT, f"image {config.runtime.runtime_image} runs nes-cli ({version or 'no version output'})")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--skip-compile", action="store_true", help="do not invoke cmake")
    parser.add_argument("--skip-image", action="store_true", help="do not build the runtime image")
    parser.add_argument("--skip-verify", action="store_true", help="do not run the image smoke check")
    parser.add_argument("--jobs", type=int, default=8, help="parallel compile jobs")
    parser.add_argument("--nes-repo", help="path to the NES checkout to build")
    args = parser.parse_args(argv)

    config = lib.load_config(args.nes_repo)
    lib.ensure_directories(config)
    if not args.skip_compile:
        compile_binaries(config, args.jobs)
    if not args.skip_image:
        build_image(config)
    if not args.skip_verify:
        verify_image(config)
    lib.log(SCRIPT, "done")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
