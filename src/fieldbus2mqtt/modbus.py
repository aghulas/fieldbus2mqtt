"""Modbus TCP, reading only.

The four read functions are the only ones this module can put in a request: there is no code here that writes, so no
option, topic or mistake elsewhere can make the bridge write.

One connection at a time, one request at a time. A request that gets no valid answer closes the connection: a late
answer can then never be taken for the answer to another request.
"""
from __future__ import annotations

import asyncio
import contextlib
import errno
import logging
import struct
import time
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from fieldbus_guard import BackendError, DeviceInfo, Reading, Target

_LOGGER = logging.getLogger(__name__)
READ_FUNCTIONS = {"coil": 1, "discrete": 2, "holding": 3, "input": 4}
BIT_TABLES = ("coil", "discrete")


class ModbusRefusal(Exception):
    """The device answered with an exception: it is there, but does not give these addresses."""

    def __init__(self, code: int) -> None:
        super().__init__(f"exception {code}")
        self.code = code


# The device or its gateway says "not now": the link is what fails, not the address.
NOT_NOW = (4, 5, 6, 10, 11)
ASK_AGAIN = 900.0        # seconds before an address the device refused is asked for again


def known_addresses(profile: Mapping[str, Any]) -> dict[str, set[int]]:
    """Addresses the profile says exist. A request that touches any other one is refused as a whole by the device."""
    known: dict[str, set[int]] = {t: set() for t in READ_FUNCTIONS}
    for p in profile["points"].values():
        a = p["access"].get("modbus")
        if a:
            known[a["table"]].update(range(a["address"], a["address"] + (2 if a["encoding"] == "f32_high_first" else 1)))
    for b in profile.get("blocks", {}).values():
        for z in b["owns"].get("modbus", []):
            if b["codec"].startswith("regin-alarms"):
                continue        # a zone where only the addresses of points exist
            known[z["table"]].update(range(z["from"], z["to"] + 1))
    return known


def ranges(targets: Iterable[Target], known: set[int], most: int, gap: int) -> list[list[Target]]:
    """Groups the targets of one table in requests, without crossing an address nobody described. A target is never cut:
    its words read at two moments could make a value the device never had."""
    out: list[list[Target]] = []
    start = end = 0
    for t in sorted(set(targets), key=lambda t: (t.address, t.count)):
        after = max(end, t.address + t.count)
        if out and t.address - end <= gap and after - start <= most and known.issuperset(range(end, t.address)):
            out[-1].append(t)
            end = after
        else:
            out.append([t])
            start, end = t.address, t.address + t.count
    return out


class ModbusTcpReader:
    """A ``fieldbus_guard`` backend that cannot write."""

    def __init__(self, link: Mapping[str, Any], profile: Mapping[str, Any], *, timeout: float = 5.0,
                 pause: float = 0.05) -> None:
        if link.get("transport", "tcp") != "tcp" or "host" not in link:
            raise ValueError("only Modbus TCP is supported by this version")
        self.host, self.port, self.unit = link["host"], link.get("port", 502), link["unit"]
        self.timeout, self.pause = timeout, pause
        channel = profile["channels"]["modbus"]
        self._most, self._gap = channel.get("max_per_request", 100), channel.get("max_gap", 0)
        self._known = known_addresses(profile)
        self._given: set[Target] = set()        # given at least once, and not refused since
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._transaction = self._turn = 0
        self._lock = asyncio.Lock()
        self.refused: dict[Target, tuple[int, float]] = {}      # refused alone -> (exception code, when)

    async def identify(self) -> DeviceInfo:
        return DeviceInfo()         # nothing in Modbus tells it for sure

    async def write(self, target: Target, raw: Any) -> None:
        raise BackendError("this bridge only reads", maybe_applied=False)

    async def close(self) -> None:
        writer, self._reader, self._writer = self._writer, None, None
        if writer is not None:
            writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(writer.wait_closed(), 1)

    async def read(self, targets: Sequence[Target]) -> dict[Target, Reading | None]:
        """Raises BackendError when the link fails. A target the device refuses is None."""
        tables: dict[str, list[Target]] = {}
        for t in targets:
            if t.channel != "modbus" or t.space not in READ_FUNCTIONS:
                raise BackendError(f"{t} is not a Modbus address", maybe_applied=False)
            if t.count > self._most:
                raise BackendError(f"{t} is longer than one request", maybe_applied=False)
            tables.setdefault(t.space, []).append(t)
        got: dict[Target, tuple[int, ...]] = {}
        async with self._lock:
            now = time.monotonic()
            left = {t for t in targets if t in self.refused}
            if left != set(targets):    # else all are asked again: a dead device must not look alive
                left = {t for t in left if now - self.refused[t][1] >= ASK_AGAIN}
            try:
                for table, wanted in tables.items():
                    await self._read_table(table, [t for t in wanted if t not in self.refused], got)
                    await self._ask_again(table, [t for t in wanted if t in left], got)
            except ModbusRefusal as e:
                await self.close()
                raise BackendError(f"the device answers it cannot now ({e})", maybe_applied=False) from e
            except OSError as e:
                # its text holds the address of the device, which must not reach the broker
                _LOGGER.debug("%s:%s: %s", self.host, self.port, e)
                await self.close()
                name = errno.errorcode.get(e.errno or 0)
                raise BackendError(type(e).__name__ + (f" ({name})" if name else ""), maybe_applied=False) from e
            except (EOFError, ValueError) as e:
                await self.close()
                raise BackendError(f"{type(e).__name__}: {e}", maybe_applied=False) from e
            except asyncio.CancelledError:
                await self.close()
                raise
        return {t: Reading.of(got[t]) if t in got else None for t in targets}

    async def _request_all(self, table: str, together: list[Target], got: dict[Target, tuple[int, ...]]) -> int | None:
        """Asks for all of them at once. Returns the code of the refusal, if any."""
        start = together[0].address
        count = max(t.address + t.count for t in together) - start
        try:
            values = await self._request(READ_FUNCTIONS[table], start, count)
        except ModbusRefusal as e:
            if e.code in NOT_NOW:
                raise
            await asyncio.sleep(self.pause)
            return e.code
        await asyncio.sleep(self.pause)
        for t in together:
            got[t] = tuple(values[t.address - start:t.address - start + t.count])
        self._given.update(together)
        return None

    async def _ask_again(self, table: str, old: list[Target], got: dict[Target, tuple[int, ...]]) -> None:
        """What was refused before, apart from what is good, and not in halves: a whole zone may be missing, and the
        search would cost two requests per address each time. One address of each request is also asked alone, another
        one each time. As soon as one answers, the old refusals are worth nothing: the next pass searches again."""
        answered = False
        self._turn += 1
        for together in ranges(old, self._known[table], self._most, 0):
            code = await self._request_all(table, together, got)
            if code is not None and len(together) > 1:
                answered = await self._request_all(table, [together[self._turn % len(together)]], got) is None or answered
            answered = answered or code is None
            for t in together:
                self.refused[t] = code or 0, time.monotonic()
        if answered:
            for t in old:
                self.refused.pop(t, None)

    async def _read_table(self, table: str, wanted: list[Target], got: dict[Target, tuple[int, ...]]) -> None:
        todo = ranges(wanted, self._known[table], self._most, self._gap)
        while todo:
            together = todo.pop(0)
            code = await self._request_all(table, together, got)
            if code is None:
                continue
            if len(together) == 1 or code not in (2, 3):
                for t in together:
                    if t in self._given:
                        self._given.discard(t)      # it was good: perhaps only for a moment, so ask at the next pass
                    else:
                        self.refused[t] = code, time.monotonic()
                continue
            # One missing address has the whole request refused: ask in halves. What was only crossed is not crossed again.
            wide = range(together[0].address, max(t.address + t.count for t in together))
            self._known[table] -= set(wide) - {a for t in together for a in range(t.address, t.address + t.count)}
            half = len(together) // 2
            for part in (together[half:], together[:half]):
                todo[:0] = ranges(part, self._known[table], self._most, self._gap)

    async def _request(self, function: int, start: int, count: int) -> list[int]:
        async with asyncio.timeout(self.timeout):
            if self._writer is None:
                self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
            assert self._reader is not None
            self._transaction = self._transaction % 65535 + 1
            self._writer.write(struct.pack(">HHHBBHH", self._transaction, 0, 6, self.unit, function, start, count))
            await self._writer.drain()
            transaction, protocol, length, unit = struct.unpack(">HHHB", await self._reader.readexactly(7))
            if (transaction, protocol, unit) != (self._transaction, 0, self.unit) or not 3 <= length <= 254:
                raise ValueError("answer to another request")
            body = await self._reader.readexactly(length - 1)
        if body[0] == function | 0x80 and len(body) == 2:
            raise ModbusRefusal(body[1])
        size = (count + 7) // 8 if function in (1, 2) else 2 * count
        if body[0] != function or body[1] != size or len(body) != size + 2:
            raise ValueError("malformed answer")
        if function in (1, 2):
            return [body[2 + i // 8] >> i % 8 & 1 for i in range(count)]
        return list(struct.unpack(f">{count}H", body[2:]))
