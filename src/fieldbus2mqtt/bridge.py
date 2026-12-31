"""Reads the devices, keeps the last message of each topic, sends them to the broker. Subscribes to no command."""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import uuid
from collections.abc import Callable, Mapping
from typing import Any

import aiomqtt
from fieldbus_guard import BackendError, Equipment, GuardError

from . import __version__, descriptor
from .codecs import CODECS
from .config import Config, ConfigError
from .device import DeviceReader, RefusedAll
from .modbus import ModbusTcpReader

_LOGGER = logging.getLogger(__name__)
NAME = "fieldbus2mqtt"
RETRY = (30.0, 900.0)           # seconds before a slow group that failed is read again: first, at most
RECONNECT = (1.0, 60.0)


def dumps(x: Any) -> str:
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def stop_if_asked() -> None:
    """Before Python 3.12, ``wait_for`` (used by aiomqtt) can lose a cancellation: a loop that never ends must look."""
    if (task := asyncio.current_task()) is not None and task.cancelling():
        raise asyncio.CancelledError


class Outbox:
    """Last message of each topic. Reading goes on without a broker; when it is back, it gets everything as it is now."""

    def __init__(self) -> None:
        self.last: dict[str, str] = {}
        self.dirty: dict[str, None] = {}
        self.event = asyncio.Event()

    def put(self, topic: str, payload: str) -> None:
        self.last[topic] = payload
        self.dirty.pop(topic, None)         # sent in the order of the last change: "online" comes after the values
        self.dirty[topic] = None
        self.event.set()

    def change(self, topic: str, payload: str) -> None:
        if self.last.get(topic) != payload:
            self.put(topic, payload)

    def again(self) -> None:
        self.dirty = dict.fromkeys(sorted(self.last, key=lambda t: t.endswith("/availability")))
        self.event.set()


class Bridge:
    def __init__(self, config: Config, *, connect: Callable[[str, Mapping[str, Any], Mapping[str, Any]], Any] | None = None) -> None:
        self.config, self.run_id, self.out = config, uuid.uuid4().hex, Outbox()
        self.base = config.base_topic
        self.readers: dict[str, DeviceReader] = {}
        self.errors: dict[str, dict[str, str | None]] = {}
        self.available: dict[str, bool | None] = {}
        self._cleaned = False
        connect = connect or self._connect
        where = str(config.site)
        try:
            site = config.site.read_bytes()
            for d in config.devices:
                where = f"{d.name} ({d.profile.name}, {config.site.name})"
                equipment = Equipment.load(d.name, d.profile.read_bytes(), site, connect, CODECS)
                if equipment.declaration["read"] != "modbus":
                    raise ConfigError(f"{d.name}: this version only reads over modbus, the site says {equipment.declaration['read']}")
                equipment.backend("modbus")
                reader = DeviceReader(d, equipment, self.run_id)
                if not reader.groups:
                    raise ConfigError(f"{d.name}: nothing to read")
                self.readers[d.name] = reader
                self.errors[d.name], self.available[d.name] = dict.fromkeys(reader.groups), None
        except (OSError, GuardError, ValueError) as e:
            raise e if isinstance(e, ConfigError) else ConfigError(f"{where}: {e}") from e

    def _connect(self, channel: str, link: Mapping[str, Any], profile: Mapping[str, Any]) -> ModbusTcpReader:
        if channel != "modbus":
            raise ConfigError(f"channel {channel} is not supported by this version")
        return ModbusTcpReader(link, profile, timeout=self.config.timeout_s, pause=self.config.pause_ms / 1000)

    # --- messages -----------------------------------------------------------------------------------------------------

    def expected_topics(self) -> set[str]:
        return {f"{self.base}/bridge/{t}" for t in ("state", "info", "descriptor")} | {
            f"{self.base}/{name}/{t}" for name, r in self.readers.items() for t in ("availability", *r.topics())}

    def info(self) -> dict[str, Any]:
        devices = {}
        for name, r in self.readers.items():
            profile = r.equipment.profile
            devices[name] = {
                "available": bool(self.available[name]),
                "channel": r.channel,
                "profile": {"id": profile["id"], "version": profile["version"], "sha256": r.equipment.sha256},
                # Modbus does not tell the version of the software: the profile is trusted, not checked
                "software": {"expected": profile.get("software"), "checked": False},
                "errors": {g: e for g, e in self.errors[name].items() if e},
                "refused": {g: ids for g, ids in r.refused.items() if ids},
                "unwatched_faults": r.unwatched,
            }
        return {"bridge": NAME, "bridge_version": __version__, "run": self.run_id, "read_only": True, "devices": devices,
                "topics": sorted(self.expected_topics())}

    def _tell(self) -> None:
        for name, there in self.available.items():
            self.out.change(f"{self.base}/{name}/availability", "online" if there else "offline")
        self.out.change(f"{self.base}/bridge/info", dumps(self.info()))

    # --- devices ------------------------------------------------------------------------------------------------------

    async def _device(self, name: str) -> None:
        loop, reader = asyncio.get_running_loop(), self.readers[name]
        due = dict.fromkeys(reader.groups, loop.time())
        failures = dict.fromkeys(reader.groups, 0)
        silent = 0                          # rounds in a row in which the device did not answer
        hold = 0.0                          # nothing is asked before: the device has just failed to answer
        cadence = reader.options.cadence
        while True:
            stop_if_asked()
            await asyncio.sleep(max(0.0, max(hold, min(due.values())) - loop.time()))
            started, reached, answered, broken = loop.time(), False, False, False
            asked = {g for g in reader.groups if due[g] <= started}
            if all(failures[g] for g in asked):
                # A group that never answers does not tell whether the device is there: ask one that does, too.
                asked.add(min(reader.groups, key=failures.__getitem__))
            # those that fail come last, or they would keep the others from ever being read
            for group in sorted((g for g in reader.groups if g in asked), key=failures.__getitem__):
                try:
                    messages = await reader.read_group(group)
                except Exception as e:
                    if not isinstance(e, GuardError):
                        _LOGGER.exception("%s: %s could not be read", name, group)
                    failures[group] += 1
                    due[group] = loop.time() + min(cadence[group], RETRY[0] * 2 ** min(failures[group] - 1, 10), RETRY[1])
                    text = str(e) if isinstance(e, GuardError) and str(e) else type(e).__name__
                    if self.errors[name][group] != text:
                        _LOGGER.warning("%s: %s: %s", name, group, text)
                    self.errors[name][group] = text
                    if isinstance(e, BackendError) and not isinstance(e, RefusedAll):
                        broken = True       # nobody answers: the other groups would only wait for the same timeout
                        hold = loop.time() + min(RETRY[0], *cadence.values())
                        break
                    answered = answered or isinstance(e, RefusedAll)
                    continue
                reached = answered = True
                failures[group], self.errors[name][group] = 0, None
                due[group] = min(due[group], started) + cadence[group]
                if due[group] <= loop.time():       # late: no burst to catch up
                    due[group] = loop.time() + cadence[group]
                for topic, body in messages.items():
                    self.out.put(f"{self.base}/{name}/{topic}", dumps(body))
            # The place is given back between two passes: some controllers accept very few connections.
            await reader.equipment.backend("modbus").close()
            if reached and self.available[name] is False:   # it is back: what failed meanwhile does not wait for its turn
                due.update({g: loop.time() for g, n in failures.items() if n})
            silent = 0 if answered else silent + 1 if broken else silent
            if reached and self.available[name] is not True:
                _LOGGER.info("%s answers", name)
                self.available[name] = True
            elif silent >= self.config.offline_after and self.available[name] is not False:
                _LOGGER.warning("%s does not answer any more", name)
                self.available[name] = False
            self._tell()

    # --- broker -------------------------------------------------------------------------------------------------------

    async def _clean(self, client: aiomqtt.Client) -> None:
        """Clears what an earlier run retained and this one does not publish (a device taken out). Only the topics that
        run listed itself, under our own prefix."""
        topic = f"{self.base}/bridge/info"
        await client.subscribe(topic, qos=1)
        old: Any = None
        with contextlib.suppress(TimeoutError, ValueError):
            async with asyncio.timeout(2):
                async for message in client.messages:
                    if message.retain:
                        old = json.loads(bytes(message.payload or b""))
                    break
        await client.unsubscribe(topic)
        if old is None:
            _LOGGER.info("No %s from an earlier run (or this account may not read it): nothing to clear", topic)
        if not isinstance(old, dict) or old.get("bridge") != NAME or not isinstance(old.get("topics"), list):
            return
        for t in old["topics"]:
            if isinstance(t, str) and t.startswith(self.base + "/") and not set(t) & set("+#") and t not in self.expected_topics():
                _LOGGER.info("Clearing %s, left by an earlier run", t)
                await client.publish(t, b"", qos=1, retain=True)

    async def _publish(self) -> None:
        b, wait = self.config.broker, RECONNECT[0]
        state = f"{self.base}/bridge/state"
        while True:
            try:
                async with aiomqtt.Client(b.host, b.port, username=b.username, password=b.password, identifier=b.client_id,
                                          will=aiomqtt.Will(state, b"offline", qos=1, retain=True)) as client:
                    _LOGGER.info("Connected to the broker")
                    if not self._cleaned:
                        await self._clean(client)
                        self._cleaned = True
                    self.out.again()
                    try:
                        await self._flush(client)
                        await client.publish(state, b"online", qos=1, retain=True)
                        wait = RECONNECT[0]
                        lost = asyncio.ensure_future(self._listen(client))
                        try:
                            while True:
                                stop_if_asked()
                                waiting = asyncio.ensure_future(self.out.event.wait())
                                try:
                                    await asyncio.wait({waiting, lost}, return_when=asyncio.FIRST_COMPLETED)
                                finally:
                                    waiting.cancel()
                                if lost.done():
                                    lost.result()       # raises MqttError
                                    break
                                await self._flush(client)
                        finally:
                            lost.cancel()
                    except (asyncio.CancelledError, aiomqtt.MqttError):
                        # Leaving is orderly even after an error, and the broker then drops the last will.
                        with contextlib.suppress(Exception, asyncio.CancelledError):
                            await client.publish(state, b"offline", qos=1, retain=True, timeout=3)
                        raise
            except aiomqtt.MqttError as e:
                _LOGGER.warning("Broker: %s; trying again in %.0f s", e, wait)
            stop_if_asked()
            await asyncio.sleep(wait)
            wait = min(wait * 2, RECONNECT[1])

    @staticmethod
    async def _listen(client: aiomqtt.Client) -> None:
        """Nothing is subscribed to: this only ends, with MqttError, when the connection drops."""
        async for _ in client.messages:
            pass

    async def _flush(self, client: aiomqtt.Client) -> None:
        self.out.event.clear()
        while self.out.dirty:
            topic = next(iter(self.out.dirty))
            payload = self.out.last[topic]
            try:
                await client.publish(topic, payload.encode(), qos=1, retain=True)
            except aiomqtt.MqttError:
                _LOGGER.warning("Broker: %s (%d bytes) was not accepted", topic, len(payload.encode()))
                raise
            if self.out.last[topic] == payload:
                self.out.dirty.pop(topic, None)

    async def run(self) -> None:
        self.out.put(f"{self.base}/bridge/descriptor", dumps(descriptor.build(list(self.readers.values()), self.base)))
        self._tell()
        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(self._publish())
                for name in self.readers:
                    tasks.create_task(self._device(name))
        finally:
            for r in self.readers.values():
                with contextlib.suppress(Exception):
                    await r.equipment.backend("modbus").close()
