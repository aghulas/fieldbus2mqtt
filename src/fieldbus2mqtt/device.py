"""One device: what is read, how often, and the messages that result. Knows neither the broker nor the bus."""
from __future__ import annotations

import datetime
import logging
import re
import zoneinfo
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from fieldbus_guard import BackendError, Equipment, Target, Unknown

from .codecs import STATUSES, ReginAlarms
from .config import GROUPS, Device

_LOGGER = logging.getLogger(__name__)
# Names a profile may give to Monday..Sunday: the descriptor counts days from 1 (Monday).
WEEKS = (
    ("1", "2", "3", "4", "5", "6", "7"),
    ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"),
    ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"),
)
HOLIDAY = ("holiday", "ferie")

Payload = dict[str, Any]


class RefusedAll(BackendError):
    """The device answers, and gives nothing of what was asked."""


def now() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


def stamp(t: datetime.datetime) -> str:
    return t.isoformat(timespec="seconds")


class DeviceReader:
    """``read_group`` reads one group and returns {topic below the device: payload}."""

    def __init__(self, options: Device, equipment: Equipment, run: str, clock: Callable[[], datetime.datetime] = now) -> None:
        self.options, self.equipment, self.run, self.clock = options, equipment, run, clock
        profile = equipment.profile
        self.points: Mapping[str, Any] = profile["points"]
        self.channel: str = equipment.declaration["read"]
        self.refused: dict[str, list[str]] = {g: [] for g in GROUPS}
        self._odd: set[str] = set()
        blocks = profile.get("blocks", {})
        kinds = {"weekly-hhmm@1": "weekly", "periods-mmdd@1": "periods", "clock-7words@1": "clock", ReginAlarms.name: "alarms"}
        self.blocks = {bid: (kinds[b["codec"]], b) for bid, b in blocks.items() if b["codec"] in kinds}
        for kind in ("clock", "alarms"):
            if sum(k == kind for k, _ in self.blocks.values()) > 1:
                raise ValueError(f"{options.name}: more than one block of kind {kind}")
        for bid, (kind, b) in self.blocks.items():
            if kind == "weekly":
                days = tuple(b["params"]["days"])
                if days[:7] not in WEEKS or len(days) > 8 or len(days) == 8 and days[7] not in HOLIDAY:
                    raise ValueError(f"{options.name}: block {bid}: days {days} are not Monday to Sunday, then the holiday")
                if bad := [c for c in b["params"]["channels"] if not re.fullmatch(r"[A-Za-z0-9_.-]+", c)]:
                    raise ValueError(f"{options.name}: block {bid}: channel {bad[0]!r} cannot be part of a topic")
        if len(self.program_topics()) < sum(len(b["params"]["channels"]) for k, b in self.blocks.values() if k == "weekly"):
            raise ValueError(f"{options.name}: two schedules would have the same topic")
        self._choose()
        most = profile["channels"].get(self.channel, {}).get("max_per_request", 100)
        for group in self.groups:
            for what, t in self._targets(group).items():
                if t.count > most:
                    raise ValueError(f"{options.name}: {what} takes {t.count} words, and one request reads {most} at most")

    def _choose(self) -> None:
        views = self.equipment.profile.get("views", {})
        chosen: dict[str, list[str]] = {"state": [], "settings": []}
        taken: set[str] = set()
        faults = [f["point"] for f in self.equipment.profile.get("faults", [])]
        loops = [p for loop in self.equipment.profile.get("loops", {}).values() for p in loop_points(loop)]
        wanted = {
            "state": [*views.get("state", []), *self.options.state, *(p for p in loops if self.points[p]["kind"] != "setting")],
            "settings": [*views.get("settings", []), *self.options.settings, *self.equipment.profile["writes"],
                         *(p for p in loops if self.points[p]["kind"] == "setting")],
        }
        for group, ids in wanted.items():
            for pid in ids:
                if pid not in self.points:
                    raise ValueError(f"{self.options.name}: the profile has no point {pid!r}")
                if pid not in taken and self._readable(pid):
                    taken.add(pid)
                    chosen[group].append(pid)
        self.state, self.settings = chosen["state"], chosen["settings"]
        for pid in (*self.options.state, *self.options.settings):
            if not self._readable(pid):
                raise ValueError(f"{self.options.name}: {pid} cannot be read here (channel, variant or secret)")
        self.fault_points = [p for p in dict.fromkeys(faults) if self._readable(p)]
        for pid in self.fault_points:
            if self.points[pid]["type"] not in ("flags", "enum", "boolean"):
                raise ValueError(f"{self.options.name}: fault {pid} is a number, and nothing says which one means no fault")
        self.unwatched = [p for p in dict.fromkeys(faults) if p not in self.fault_points and self._installed(p)]
        if self.unwatched:
            _LOGGER.warning("%s: faults that cannot be read over %s: %s", self.options.name, self.channel, ", ".join(self.unwatched))
        self.alarms = self._alarm_points()

    def _readable(self, pid: str) -> bool:
        """Read over the channel in service only: never another one in its place. A secret is never read."""
        p = self.points[pid]
        return self.channel in p["access"] and not p.get("secret") and self._installed(pid)

    def _installed(self, pid: str) -> bool:
        p = self.points[pid]
        return "variant" not in p or p["variant"] in self.equipment.declaration.get("variants", [])

    def _alarm_points(self) -> dict[str, tuple[Target, Target | None]]:
        """{status point: (its address, the address of its alarm point)}."""
        block = next((b for k, b in self.blocks.values() if k == "alarms"), None)
        if block is None or self.channel != "modbus":
            return {}
        zones, offset = block["owns"]["modbus"], block["params"]["point_offset"]
        known = {(a["table"], a["address"]) for p in self.points.values() if (a := p["access"].get("modbus"))}
        out: dict[str, tuple[Target, Target | None]] = {}
        for pid, p in self.points.items():
            a = p["access"].get("modbus")
            if a and self._readable(pid) and any(z["table"] == a["table"] == "input" and z["from"] <= a["address"] <= z["to"] for z in zones):
                at = a["address"] + offset
                point = Target("modbus", "discrete", at) if ("discrete", at) in known else None
                out[pid] = (Target("modbus", "input", a["address"]), point)
        return out

    @property
    def groups(self) -> list[str]:
        there = {"state": self.state, "settings": self.settings, "faults": self.alarms or self.fault_points,
                 "schedules": self.channel == "modbus" and any(k != "alarms" for k, _ in self.blocks.values())}
        return [g for g in GROUPS if there[g]]

    def program_topics(self) -> dict[str, tuple[str, str]]:
        """{topic: (block, channel)}"""
        weekly = {bid: b for bid, (k, b) in self.blocks.items() if k == "weekly"}
        return {f"program/{c if len(weekly) == 1 else f'{bid}.{c}'}": (bid, c)
                for bid, b in weekly.items() for c in b["params"]["channels"]}

    def topics(self) -> list[str]:
        out = [g for g in ("state", "settings", "faults") if g in self.groups]
        if "schedules" in self.groups:
            out += self.program_topics()
            out += [f"periods/{bid}" for bid, (k, _) in self.blocks.items() if k == "periods"]
            out += ["clock"] if any(k == "clock" for k, _ in self.blocks.values()) else []
        return out

    # --- reading ------------------------------------------------------------------------------------------------------

    async def read_group(self, group: str) -> dict[str, Payload]:
        """Raises BackendError when the device did not answer, or refused everything: then nothing is to be published."""
        started = self.clock()
        got = await {"state": self._points_group, "settings": self._points_group, "faults": self._faults,
                     "schedules": self._schedules}[group](group)
        head = {"_updated": stamp(started), "_run": self.run}
        return {topic: {**body, **head} for topic, body in got.items()}

    def _targets(self, group: str) -> dict[str, Target]:
        """Each target is what must be read at one moment to make sense: a value, a day of a schedule, a period, the clock."""
        if group in ("state", "settings"):
            return {p: self.equipment.target(p, self.channel) for p in getattr(self, group)}
        out: dict[str, Target] = {}
        if group == "faults":
            out = {p: self.equipment.target(p, self.channel) for p in self.fault_points}
            for pid, (status, point) in self.alarms.items():
                out[f"status {pid}"] = status
                if point is not None:
                    out[f"point {pid}"] = point
            return out
        for bid, (kind, b) in self.blocks.items():
            if kind == "alarms":
                continue
            q = b["params"]
            total = self.equipment.codecs[b["codec"]].length(q)
            size = {"weekly": 2 * q.get("slots", 0), "periods": 2, "clock": total}[kind]
            for i in range(0, total, size):
                out[f"{bid} {i}"] = Target("modbus", "holding", q["base"] + i, size)
        return out

    async def _fetch(self, group: str) -> dict[str, Any]:
        targets = self._targets(group)
        got = await self.equipment.backend(self.channel).read(list(targets.values()))
        raw = {k: r.value for k, t in targets.items() if (r := got.get(t)) is not None}
        self.refused[group] = sorted(set(targets) - set(raw))
        if targets and not raw:
            raise RefusedAll("the device refuses every address asked for", maybe_applied=False)
        return raw

    def _value(self, pid: str, raw: Any) -> tuple[bool, Any]:
        """(is there something to publish, value)."""
        p = self.points[pid]
        v = self.equipment.decode(pid, self.channel, raw)
        if isinstance(v, Unknown):
            if pid not in self._odd:
                self._odd.add(pid)
                _LOGGER.warning("%s: %s reads %s, which the profile does not explain", self.options.name, pid, raw)
            # a code out of the list is shown as it is; a number that is none says nothing
            return (True, raw[0]) if p["type"] == "enum" and isinstance(raw, tuple) else (False, None)
        if p["type"] == "number" and v is not None and "decimals" in p:
            v = round(v, p["decimals"])
            v = int(v) if p["decimals"] == 0 else v
        return True, v

    async def _points_group(self, group: str) -> dict[str, Payload]:
        raw = await self._fetch(group)
        values = {p: self._value(p, r) for p, r in raw.items()}
        return {group: {p: v for p, (there, v) in values.items() if there}}

    async def _faults(self, group: str) -> dict[str, Payload]:
        raw = await self._fetch(group)
        names = ("active", "without_class", *sorted({*STATUSES.values()} - {"active"}), "unknown") if self.alarms else ("active",)
        lists: dict[str, list[dict[str, Any]]] = {k: [] for k in names}
        unread = 0
        for pid in self.alarms:
            if f"status {pid}" not in raw:
                unread += 1
                continue
            status = raw[f"status {pid}"][0]
            point = raw.get(f"point {pid}", (None,))[0]
            if (where := ReginAlarms.sort(status, point)) is not None:
                lists[where].append({"code": self.code(pid), **({"status": status} if where == "unknown" else {})})
        ignored = {f["point"]: set(f.get("ignore", [])) for f in self.equipment.profile.get("faults", [])}
        for pid in self.fault_points:
            there, v = self._value(pid, raw[pid]) if pid in raw else (False, None)
            if not there or v is None:
                unread += 1
            elif isinstance(v, dict):
                lists["active"] += [{"code": f"{pid}.{n}"} for n, on in v.items() if on and n not in ignored[pid]]
                known = sum(set(self.points[pid]["flags"].values()))
                if isinstance(raw[pid], tuple) and (more := raw[pid][0] & ~known):
                    lists.setdefault("unknown", []).append({"code": pid, "bits": more})
            elif v not in ignored[pid] and v is not False:
                lists["active"].append({"code": pid if v is True else f"{pid}.{v}"})
        if unread:
            # an empty list would say that all is well
            lists = {k: v for k, v in lists.items() if v or k != "active"}
        return {"faults": {**lists, "unread": unread}}

    def code(self, pid: str) -> str:
        """What the manual calls it."""
        codes = self.points[pid].get("vendor_codes") or [{"code": pid}]
        return codes[0]["code"]

    async def _schedules(self, group: str) -> dict[str, Payload]:
        codecs = self.equipment.codecs
        raw = await self._fetch(group)

        def words(bid: str, start: int, count: int) -> tuple[int, ...] | None:
            """The words of a block, put together again; None when the device did not give them all."""
            parts = [(i, raw.get(name)) for name, i in places if name.startswith(f"{bid} ") and start <= i < start + count]
            return None if any(p is None for _, p in parts) else tuple(w for _, p in sorted(parts) for w in p)

        places = [(name, int(name.rsplit(" ", 1)[1])) for name in self._targets(group)]
        out: dict[str, Payload] = {}
        for topic, (bid, channel) in self.program_topics().items():
            q = self.blocks[bid][1]["params"]
            size = codecs["weekly-hhmm@1"].length(q) // len(q["channels"])
            at = q["channels"].index(channel) * size
            got = words(bid, at, size)
            read = codecs["weekly-hhmm@1"].decode(q, at, got) if got else None
            out[topic] = {**weekly_payload(q["days"], None if read is None or isinstance(read, Unknown) else read[channel]),
                          "raw": raw_words(got)}
        for bid, (kind, b) in self.blocks.items():
            if kind not in ("periods", "clock"):
                continue
            got = words(bid, 0, codecs[b["codec"]].length(b["params"]))
            if kind == "periods":
                read = codecs[b["codec"]].decode(b["params"], 0, got) if got else None
                out[f"periods/{bid}"] = {"periods": None if isinstance(read, Unknown) else read, "raw": raw_words(got)}
            else:
                out["clock"] = {**clock_payload(got, b["params"]["timezone"], self.clock()), "raw": raw_words(got)}
        return out


def loop_points(loop: Mapping[str, Any]) -> Iterable[str]:
    yield from (loop[k] for k in ("setpoint", "setpoint_setting", "measured") if loop.get(k))
    yield from (a["point"] for a in loop.get("actuators", []))


def raw_words(words: tuple[int, ...] | None) -> list[int] | None:
    """What the device holds, also when it makes no sense: the decoded form drops the unused slots, and so their places."""
    return None if words is None else list(words)


def weekly_payload(days: list[str], read: Mapping[str, list[list[str]]] | None) -> Payload:
    """``days`` goes from "1" to "7" as the descriptor wants; the holiday is beside it. null = could not be read."""
    def ranges(day: str) -> list[str]:
        return [f"{a}-{b}" for a, b in read[day] if a != b]     # a slot of no length switches nothing on

    out: Payload = {"days": None if read is None else {str(i): ranges(d) for i, d in enumerate(days[:7], 1)}}
    if len(days) > 7:
        out["holiday"] = None if read is None else ranges(days[7])
    return out


def clock_payload(words: tuple[int, ...] | None, timezone: str, reference: datetime.datetime) -> Payload:
    """Minute, hour, day of the week, week, day, month, year. ``offset_s`` is positive when the device is ahead; the
    device gives no second, so it is only good to the minute."""
    empty = {"device_time": None, "offset_s": None}
    if not words:
        return empty
    minute, hour, _, _, day, month, year = words
    try:
        local = datetime.datetime(2000 + year, month, day, hour, minute)
        zone = zoneinfo.ZoneInfo(timezone)
    except (ValueError, zoneinfo.ZoneInfoNotFoundError):
        return empty
    # When the hour changes, a local time exists twice: the reading nearest to ours is the right one. One that does not
    # exist comes from a device that has not changed its hour yet, or that is a little ahead: read it with our offset.
    here = reference.astimezone(datetime.UTC).replace(second=0, microsecond=0)
    both = [local.replace(tzinfo=zone, fold=f).astimezone(datetime.UTC) for f in (0, 1)]
    real = [t for t in both if t.astimezone(zone).replace(tzinfo=None) == local]
    real = real or [local.replace(tzinfo=datetime.timezone(reference.astimezone(zone).utcoffset()))]
    offset = min(((t - here).total_seconds() for t in real), key=abs)
    return {"device_time": local.isoformat(timespec="minutes"), "offset_s": int(offset)}
