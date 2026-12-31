"""The bridge as a process of its own, with a real broker."""
import asyncio
import contextlib
import itertools
import json
import os
import signal
import sys

import aiomqtt
import pytest
from conftest import Device, demo
from fieldbus_guard import BackendError

from fieldbus2mqtt.bridge import Bridge, Outbox
from fieldbus2mqtt.config import load

FAST = "cadence_s = {state = 10, faults = 10, settings = 10, schedules = 10}\n"


class Bus:
    """What the broker holds, as a client sees it."""

    def __init__(self, port):
        self.port, self.last, self.seen = port, {}, []

    async def __aenter__(self):
        self.task = asyncio.create_task(self.listen())
        return self

    async def __aexit__(self, *_):
        self.task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self.task

    async def listen(self):
        while True:
            with contextlib.suppress(aiomqtt.MqttError):
                async with aiomqtt.Client("127.0.0.1", self.port) as c:
                    await c.subscribe("#")
                    async for m in c.messages:
                        text = bytes(m.payload).decode()
                        self.seen.append((str(m.topic), text))
                        self.last[str(m.topic)] = text
            await asyncio.sleep(0.1)

    async def until(self, test, seconds=8):
        async with asyncio.timeout(seconds):
            while not test(self.last):
                await asyncio.sleep(0.02)


@contextlib.asynccontextmanager
async def running(path):
    p = await asyncio.create_subprocess_exec(sys.executable, "-m", "fieldbus2mqtt", str(path), stderr=asyncio.subprocess.DEVNULL)
    try:
        yield p
    finally:
        if p.returncode is None:
            p.kill()
            await p.wait()


async def test_life_of_the_bridge(device, setup, broker):
    path = setup({"demo": device.port}, broker=broker.port)
    async with Bus(broker.port) as bus, running(path) as p:
        await bus.until(lambda x: x.get("fieldbus/bridge/state") == x.get("fieldbus/demo/availability") == "online"
                        and "fieldbus/demo/program/operation" in x)
        info = json.loads(bus.last["fieldbus/bridge/info"])
        assert info["read_only"] and set(info["topics"]) == set(bus.last)
        assert json.loads(bus.last["fieldbus/demo/state"])["supply_temperature"] == 18.5
        assert json.loads(bus.last["fieldbus/demo/state"])["_run"] == info["run"]
        # the availability never says online before there are values
        first = next(i for i, m in enumerate(bus.seen) if m == ("fieldbus/demo/availability", "online"))
        assert any(t == "fieldbus/demo/state" for t, _ in bus.seen[:first])
        # a message on what could look like a command changes nothing
        async with aiomqtt.Client("127.0.0.1", broker.port) as c:
            await c.publish("fieldbus/demo/set", '{"supply_setpoint": 25}')
            await c.publish("fieldbus/demo/settings/set", "25")
        await asyncio.sleep(0.3)
        assert {f for f, _, _ in device.requests} <= {1, 2, 3, 4} and device.words["holding"][10] == 200
        assert device.open == 0 and device.most_open == 1       # the place is given back
        p.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(p.wait(), 5) == 0
        await bus.until(lambda x: x["fieldbus/bridge/state"] == "offline", 2)


async def test_killed(device, setup, broker):
    async with Bus(broker.port) as bus, running(setup({"demo": device.port}, broker=broker.port)) as p:
        await bus.until(lambda x: x.get("fieldbus/bridge/state") == "online")
        os.kill(p.pid, signal.SIGKILL)
        await bus.until(lambda x: x["fieldbus/bridge/state"] == "offline", 3)


async def test_broker_restarts_empty(device, setup, broker):
    async with Bus(broker.port) as bus, running(setup({"demo": device.port}, broker=broker.port)):
        await bus.until(lambda x: x.get("fieldbus/demo/availability") == "online")
        broker.stop()
        bus.last.clear()
        await asyncio.sleep(0.3)
        broker.start()
        await bus.until(lambda x: x.get("fieldbus/bridge/state") == "online" and x.get("fieldbus/demo/availability") == "online"
                        and "fieldbus/demo/state" in x and "fieldbus/bridge/descriptor" in x)


async def test_what_an_earlier_run_left(device, setup, broker):
    other = Device()
    demo(other)
    await other.start()
    async with aiomqtt.Client("127.0.0.1", broker.port) as c:
        await c.publish("fieldbus/stranger", "x", retain=True)
    async with running(setup({"demo": device.port, "gone": other.port}, broker=broker.port)) as p, Bus(broker.port) as bus:
        await bus.until(lambda x: x.get("fieldbus/gone/availability") == "online")
        p.send_signal(signal.SIGTERM)
        await p.wait()
    async with running(setup({"demo": device.port}, broker=broker.port)), Bus(broker.port) as bus:
        await bus.until(lambda x: x.get("fieldbus/bridge/state") == "online")     # said after the cleaning
    async with Bus(broker.port) as bus:
        await bus.until(lambda x: "fieldbus/demo/state" in x)
        await asyncio.sleep(0.2)
        assert not [t for t in bus.last if "/gone/" in t]
        assert bus.last["fieldbus/stranger"] == "x"             # not ours
    await other.stop()


@pytest.fixture
def quick(monkeypatch):
    """Cadences shorter than the configuration accepts, for what happens over several rounds."""
    monkeypatch.setattr("fieldbus2mqtt.config.MIN_CADENCE", 0.05)
    monkeypatch.setattr("fieldbus2mqtt.bridge.RETRY", (0.05, 0.1))
    return "cadence_s = {state = 0.1, faults = 0.1, settings = 0.1, schedules = 0.1}\n"


async def test_one_device_down_does_not_touch_the_other(device, setup, quick):
    other = Device()
    demo(other)
    await other.start()
    b = Bridge(load(setup({"demo": device.port, "other": other.port}, device=quick), {}))
    tasks = [asyncio.create_task(b._device(n)) for n in b.readers]

    async def until(name, value):
        async with asyncio.timeout(5):
            while b.out.last.get(f"fieldbus/{name}/availability") != value:
                await asyncio.sleep(0.01)
    try:
        await until("demo", "online")
        await until("other", "online")
        other.mute = True
        before = len(other.requests)
        await until("other", "offline")
        assert len(other.requests) - before <= 5                # not one timeout per group
        old = json.loads(b.out.last["fieldbus/other/state"])
        b.out.last.pop("fieldbus/demo/state")
        await asyncio.sleep(0.3)
        assert "fieldbus/demo/state" in b.out.last and b.out.last["fieldbus/demo/availability"] == "online"
        assert json.loads(b.out.last["fieldbus/other/state"]) == old        # its values keep their time
        assert json.loads(b.out.last["fieldbus/bridge/info"])["devices"]["other"]["errors"]
        other.mute = False
        await until("other", "online")
        async with asyncio.timeout(1):
            while json.loads(b.out.last["fieldbus/bridge/info"])["devices"]["other"]["errors"]:
                await asyncio.sleep(0.01)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await other.stop()


async def test_one_lost_round_is_not_offline(device, setup, quick):
    b = Bridge(load(setup({"demo": device.port}, device=quick), {}))
    task = asyncio.create_task(b._device("demo"))
    try:
        async with asyncio.timeout(5):
            while b.available["demo"] is not True:
                await asyncio.sleep(0.01)
            device.mute = True
            while not any(b.errors["demo"].values()):
                await asyncio.sleep(0.01)
            device.mute = False
            await asyncio.sleep(0.5)
        assert b.available["demo"] is True
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@contextlib.asynccontextmanager
async def reading(path):
    b = Bridge(load(path, {}))
    task = asyncio.create_task(b._device("demo"))
    try:
        yield b
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def until(test, seconds=5):
    async with asyncio.timeout(seconds):
        while not test():
            await asyncio.sleep(0.01)


async def test_a_dead_device_with_refused_points_goes_offline(device, setup, quick, profile):
    del device.words["input"][0], device.words["holding"][21], device.words["holding"][131]
    profile["faults"] = []
    async with reading(setup({"demo": device.port}, device=quick, profile=profile)) as b:
        r = b.readers["demo"]
        await until(lambda: b.available["demo"] and all(r.refused[g] for g in r.groups))
        await device.stop()
        await until(lambda: b.available["demo"] is False)
        assert "127.0.0.1" not in json.dumps(b.info()) and str(device.port) not in json.dumps(b.info()["devices"])


async def test_one_request_per_round_to_a_dead_device(device, setup, quick, monkeypatch):
    monkeypatch.setattr("fieldbus2mqtt.bridge.RETRY", (1.0, 9.0))
    device.mute = True
    async with reading(setup({"demo": device.port}, device="cadence_s = {state = 1, faults = 1, settings = 1, schedules = 1}")) as b:
        await asyncio.sleep(0.9)
        assert len(device.requests) == 1 and b.available["demo"] is None


async def test_a_group_that_never_answers_backs_off(device, setup, quick, monkeypatch):
    monkeypatch.setattr("fieldbus2mqtt.bridge.RETRY", (0.5, 9.0))
    device.silent = {100, 108, 116, 124}
    async with reading(setup({"demo": device.port}, device="cadence_s = {state = 0.1, faults = 0.1, settings = 0.1, schedules = 9}")) as b:
        await asyncio.sleep(3)
        asked = [q for q in device.requests if q[1] >= 100 and q[0] == 3]
        assert 2 <= len(asked) <= 4 and b.available["demo"] is True         # about 0, 0.8, 2.1 s
        assert len(device.requests) > 30                                    # the others are read as usual


async def test_a_lost_cancellation_does_not_keep_it_alive(device, setup, broker, monkeypatch):
    """Python 3.11: wait_for may give its result instead of the cancellation."""
    b = Bridge(load(setup({"demo": device.port}, broker=broker.port), {}))
    real, lost = aiomqtt.Client.publish, []

    async def publish(self, topic, *a, **k):
        await real(self, topic, *a, **k)
        if topic.endswith("/availability") and not lost:
            lost.append(topic)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(1)
    monkeypatch.setattr(aiomqtt.Client, "publish", publish)
    task = asyncio.create_task(b.run())
    done, _ = await asyncio.wait({task}, timeout=5)
    assert done and lost
    async with Bus(broker.port) as bus:
        await bus.until(lambda x: x.get("fieldbus/bridge/state") == "offline", 2)


async def test_leaving_after_a_broker_that_stalls(device, setup, broker, monkeypatch):
    """The client then leaves politely, and the broker drops the last will: the bridge must say it itself."""
    real, failed = aiomqtt.Client.publish, []

    async def publish(self, topic, *a, **k):
        if topic == "fieldbus/demo/state":
            failed.append(topic)
            raise aiomqtt.MqttError("Operation timed out")
        await real(self, topic, *a, **k)
    monkeypatch.setattr(aiomqtt.Client, "publish", publish)
    monkeypatch.setattr("fieldbus2mqtt.bridge.RECONNECT", (30.0, 60.0))
    b = Bridge(load(setup({"demo": device.port}, broker=broker.port), {}))
    task = asyncio.create_task(b.run())
    try:
        await until(lambda: failed)
        async with Bus(broker.port) as bus:
            await bus.until(lambda x: x.get("fieldbus/bridge/state") == "offline", 3)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def virtual(reader_groups, dead, hours=2, offline_after=3, cadence=None):
    """The real loop of a device in a time of its own: (times each group was read, number of times it was said offline)."""
    cadence = {"state": 60.0, "faults": 60.0, "settings": 300.0, "schedules": 900.0} | (cadence or {})
    loop = asyncio.get_running_loop()
    clock, reads, asked = [0.0], {g: [] for g in reader_groups}, []

    class Reader:
        def __init__(self):
            self.groups, self.refused = list(reader_groups), {}

        async def read_group(self, group):
            asked.append((clock[0], group))
            if group in dead or "all" in dead:
                clock[0] += 5
                raise BackendError("TimeoutError", maybe_applied=False)
            clock[0] += 0.5
            reads[group].append(clock[0])
            return {}

    class Backend:
        async def close(self):
            pass

    b = object.__new__(Bridge)
    b.base, b.out, offline = "x", Outbox(), []
    b.config = type("C", (), {"offline_after": offline_after})
    r = Reader()
    r.options = type("O", (), {"cadence": cadence})
    r.equipment = type("E", (), {"backend": lambda self, c: Backend()})()
    b.readers, b.errors, b.available = {"d": r}, {"d": {}}, {"d": None}
    b.errors["d"] = dict.fromkeys(reader_groups)
    b._tell = lambda: offline.append(clock[0]) if b.available["d"] is False else None

    async def sleep(s):
        clock[0] += s
        if clock[0] > hours * 3600:
            raise asyncio.CancelledError
        await real(0)
    real = asyncio.sleep
    with pytest.MonkeyPatch.context() as m:
        m.setattr("fieldbus2mqtt.bridge.asyncio.sleep", sleep)
        m.setattr(loop, "time", lambda: clock[0])
        with contextlib.suppress(asyncio.CancelledError):
            await b._device("d")
    return reads, offline, asked


ALL = ("state", "faults", "settings", "schedules")


@pytest.mark.parametrize("dead", [d for n in (1, 2) for d in itertools.combinations(ALL, n)])
@pytest.mark.parametrize("cadence", [{}, {"state": 10.0}, {"faults": 10.0}, {"settings": 10.0}, {"state": 300.0, "faults": 300.0}])
async def test_groups_that_never_answer_leave_the_others_alone(dead, cadence):
    reads, offline, _ = await virtual(ALL, dead, cadence=cadence)
    every = {"state": 60, "faults": 60, "settings": 300, "schedules": 900} | cadence
    for g in set(ALL) - set(dead):
        gaps = [b - a for a, b in itertools.pairwise([0, *reads[g], 7200])]
        assert max(gaps) <= every[g] + 120, g
    assert not offline


async def test_a_device_that_dies_is_said_offline_after_three_requests():
    _, offline, asked = await virtual(ALL, {"all"}, hours=0.2)
    before = [t for t, _ in asked if t < offline[0]]
    assert len(before) == 3 and offline[0] < 120 and all(b - a >= 30 for a, b in itertools.pairwise(before))


async def test_a_lost_cancellation_in_a_device(device, setup, quick):
    b = Bridge(load(setup({"demo": device.port}, device=quick), {}))
    backend = b.readers["demo"].equipment.backend("modbus")
    real, lost = backend.close, []

    async def close():
        await real()
        if not lost:
            lost.append(1)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(1)
    backend.close = close
    task = asyncio.create_task(b._device("demo"))
    done, _ = await asyncio.wait({task}, timeout=2)
    task.cancel()
    assert done and lost


async def test_a_lost_cancellation_without_a_broker(setup, monkeypatch):
    class Client:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(1)
            raise aiomqtt.MqttError("no")

        async def __aexit__(self, *a):
            pass
    monkeypatch.setattr("fieldbus2mqtt.bridge.aiomqtt.Client", Client)
    monkeypatch.setattr("fieldbus2mqtt.bridge.RECONNECT", (0.01, 0.01))
    b = Bridge(load(setup({"demo": 1}), {}))
    task = asyncio.create_task(b._publish())
    done, _ = await asyncio.wait({task}, timeout=2)
    entered = task.cancelling()
    task.cancel()
    assert done and entered == 1
