"""Command line: run the bridge, check its configuration, or read each device once and print."""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import signal
import sys
from pathlib import Path

from fieldbus_guard import GuardError

from . import __version__, descriptor
from .bridge import Bridge
from .config import ConfigError, load


async def _run(bridge: Bridge) -> None:
    task = asyncio.current_task()
    assert task is not None
    for s in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(s, task.cancel)
    with contextlib.suppress(asyncio.CancelledError):
        await bridge.run()


async def _once(bridge: Bridge) -> int:
    failed, out = 0, {}
    for name, r in bridge.readers.items():
        for group in r.groups:
            try:
                out.update({f"{bridge.base}/{name}/{t}": b for t, b in (await r.read_group(group)).items()})
            except GuardError as e:
                failed = 1
                print(f"{name}: {group}: {e}", file=sys.stderr)
        await r.equipment.backend("modbus").close()
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return failed


def main() -> int:
    p = argparse.ArgumentParser(prog="fieldbus2mqtt", description="Read-only MQTT bridge for building equipment.")
    p.add_argument("config", type=Path)
    p.add_argument("--version", action="version", version=__version__)
    what = p.add_mutually_exclusive_group()
    what.add_argument("--check", action="store_true", help="check the configuration, contact nothing")
    what.add_argument("--once", action="store_true", help="read each device once and print, without a broker")
    what.add_argument("--descriptor", action="store_true", help="print the regulation descriptor, contact nothing")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        bridge = Bridge(load(a.config))
    except ConfigError as e:
        print(f"Configuration refused: {e}", file=sys.stderr)
        return 2
    if a.check:
        print(", ".join(f"{n}: {len(r.state)} values, {len(r.settings)} settings, {len(r.alarms)} alarms" for n, r in bridge.readers.items()))
        return 0
    if a.descriptor:
        print(json.dumps(descriptor.build(list(bridge.readers.values()), bridge.base), ensure_ascii=False, indent=1))
        return 0
    if a.once:
        return asyncio.run(_once(bridge))
    asyncio.run(_run(bridge))
    return 0


if __name__ == "__main__":
    sys.exit(main())
