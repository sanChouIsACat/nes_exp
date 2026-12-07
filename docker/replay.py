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

"""Replays the prepared ACN streams to the MQTT broker at a configurable event-time acceleration.

The container mounts the prepared directory (`data/acn/prepared`) read-only and publishes:

    acn/<charger>/series    one CSV row per sample (ts, charger_id, session_id, current_a, ...)
    acn/<charger>/session   one CSV row per session at its start timestamp

`speed` is event-time seconds per wall-clock second, e.g. 600 means one hour of data in six seconds.
"""

from __future__ import annotations

import argparse
import itertools
import signal
import sys
import time
from pathlib import Path

import paho.mqtt.client as mqtt

from replay_core import iter_events, schedule


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True, help="prepared directory with series/ and sessions/")
    parser.add_argument("--broker", default="nes-exp-mqtt")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--speed", type=float, required=True, help="event-time seconds per wall-clock second")
    parser.add_argument("--max-events", type=int, default=0, help="stop after N events (smoke)")
    parser.add_argument("--qos", type=int, default=1)
    parser.add_argument("--chargers", default="", help="comma-separated charger subset for a shard")
    args = parser.parse_args(argv)

    chargers = {item.replace("-", "_") for item in args.chargers.split(",") if item} or None
    events = schedule(iter_events(args.data, chargers=chargers), args.speed, args.max_events)
    try:
        first_event = next(events)
    except StopIteration:
        print("no events to replay", file=sys.stderr)
        return 1

    client = mqtt.Client(client_id="acn-replay")
    client.max_inflight_messages_set(0)
    client.connect(args.broker, args.port, keepalive=60)
    client.loop_start()

    stop = False

    def handle(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, handle)
    signal.signal(signal.SIGTERM, handle)

    start_event = first_event.ts_ms
    start_wall = time.monotonic()
    published = 0
    for event in itertools.chain([first_event], events):
        if stop:
            break
        target = start_wall + (event.ts_ms - start_event) / 1000.0 / args.speed
        delay = target - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        client.publish(event.topic, event.payload, qos=args.qos)
        published += 1
        if published % 5000 == 0:
            print(f"replayed {published} events", flush=True)

    client.loop_stop()
    client.disconnect()
    print(f"replayed {published} events", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
