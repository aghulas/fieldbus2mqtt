import ast
import struct
import time
from pathlib import Path

import pytest
from fieldbus_guard import BackendError, Target

from fieldbus2mqtt import modbus
from fieldbus2mqtt.modbus import ModbusTcpReader, known_addresses, ranges


def reader(device, profile, **k):
    return ModbusTcpReader({"host": "127.0.0.1", "port": device.port, "unit": 1}, profile, timeout=0.3, pause=0, **k)


def at(table, address, count=1):
    return Target("modbus", table, address, count)


def spans(targets, known, most, gap):
    return [(g[0].address, max(t.address + t.count for t in g) - g[0].address) for g in ranges(targets, known, most, gap)]


def test_ranges():
    known = set(range(100)) - {20}

    def one(*addresses):
        return [at("holding", a) for a in addresses]
    assert spans(one(1, 2, 5), known, 47, 8) == [(1, 5)]
    assert spans(one(1, 2, 5), known, 47, 0) == [(1, 2), (5, 1)]
    assert spans(one(18, 19, 21), known, 47, 8) == [(18, 2), (21, 1)]          # never across a hole
    assert spans(one(*range(50)), set(range(50)), 47, 8) == [(0, 47), (47, 3)]
    assert spans([], known, 47, 8) == []
    assert spans([at("holding", 12, 2), at("holding", 14, 2)], known, 3, 0) == [(12, 2), (14, 2)]     # a target is never cut


async def test_reads_every_table(device, profile):
    r = reader(device, profile)
    got = await r.read([at("input", 0), at("coil", 0), at("holding", 12, 2)])
    assert got[at("input", 0)].value == (185,) and got[at("coil", 0)].value == (0,)
    assert struct.unpack(">f", struct.pack(">HH", *got[at("holding", 12, 2)].value))[0] == 1500
    await r.close()


async def test_a_refused_address_does_not_hide_the_others(device, profile):
    del device.words["input"][5]
    r = reader(device, profile)
    got = await r.read([at("input", 0), at("input", 5)])
    assert got[at("input", 0)].value == (185,) and got[at("input", 5)] is None and {t: code for t, (code, _) in r.refused.items()} == {at("input", 5): 2}
    await r.close()


@pytest.mark.parametrize("code", [4, 5, 6, 10, 11])
async def test_not_now_is_a_failure_of_the_link(device, profile, code):
    device.exception = code
    with pytest.raises(BackendError):
        await reader(device, profile).read([at("input", 0)])


async def test_a_late_answer_is_never_taken_for_another(device, profile):
    r = reader(device, profile)
    device.delay = 0.4
    with pytest.raises(BackendError):
        await r.read([at("input", 0)])
    device.delay = 0
    assert (await r.read([at("holding", 10)]))[at("holding", 10)].value == (200,)
    assert device.connections == 2
    await r.close()


@pytest.mark.parametrize("mangle", [
    lambda f: b"\xff\xff" + f[2:],                          # another transaction
    lambda f: f[:6] + b"\x09" + f[7:],                      # another unit
    lambda f: f[:7] + b"\x03" + f[8:],                      # another function
    lambda f: f[:8] + b"\x04" + f[9:],                      # wrong size
    lambda f: f[:4] + b"\x00\x01" + f[6:],                  # impossible length
    lambda f: f[:-1],                                       # cut short
])
async def test_a_wrong_answer_is_refused(device, profile, mangle):
    device.mangle = mangle
    with pytest.raises(BackendError):
        await reader(device, profile).read([at("input", 0)])


async def test_no_device(profile, device):
    await device.stop()
    with pytest.raises(BackendError):
        await reader(device, profile).read([at("input", 0)])


async def test_it_cannot_write(device, profile):
    with pytest.raises(BackendError) as e:
        await reader(device, profile).write(at("holding", 10), (1,))
    assert not e.value.maybe_applied and not device.requests
    assert set(modbus.READ_FUNCTIONS.values()) == {1, 2, 3, 4}
    # the only frame of the module is built in _request, and _request is only called with READ_FUNCTIONS
    tree = ast.parse(Path(modbus.__file__).read_text())
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)]
    assert sum(c.func.attr == "write" for c in calls) == 1
    asked = [c for c in calls if c.func.attr == "_request"]
    assert len(asked) == 1 and ast.unparse(asked[0].args[0]) == "READ_FUNCTIONS[table]"


async def test_against_pymodbus(profile):
    """The frames are also understood by a server that is not ours."""
    from pymodbus.client import AsyncModbusTcpClient  # noqa: F401 - the same package provides the server
    from pymodbus.server import ModbusTcpServer
    try:
        from pymodbus.simulator import DataType, SimData, SimDevice
    except ImportError:
        pytest.skip("this version of pymodbus has another simulator")
    regs = SimData(0, values=[185, 65000, 3], datatype=DataType.REGISTERS)
    server = ModbusTcpServer(SimDevice(1, simdata=[regs]), address=("127.0.0.1", 0))
    await server.serve_forever(background=True)
    try:
        port = server.transport.sockets[0].getsockname()[1]
        r = ModbusTcpReader({"host": "127.0.0.1", "port": port, "unit": 1}, profile, timeout=2, pause=0)
        r._known["holding"] = {0, 1, 2}
        got = await r.read([at("holding", 0, 3)])
        assert got[at("holding", 0, 3)].value == (185, 65000, 3)
        await r.close()
    finally:
        await server.shutdown()


def test_known_addresses(profile):
    known = known_addresses(profile)
    assert {12, 13, 14, 15, 100, 131} <= known["holding"] and 132 not in known["holding"] and 11 not in known["holding"]


async def test_a_float_is_read_in_one_request(device, profile):
    profile["channels"]["modbus"]["max_per_request"] = 3
    r = reader(device, profile)
    await r.read([at("holding", 12, 2), at("holding", 14, 2)])
    assert [q[1:] for q in device.requests] == [(12, 2), (14, 2)]
    await r.close()


async def test_good_neighbours_of_a_missing_address(device, profile, monkeypatch):
    del device.words["holding"][21]
    profile["channels"]["modbus"]["max_gap"] = 8
    r = reader(device, profile)
    # 21 is only crossed: it is found missing once, then never crossed again
    got = await r.read([at("holding", 20), at("holding", 22)])
    assert got[at("holding", 20)] and got[at("holding", 22)] and not r.refused
    device.requests.clear()
    await r.read([at("holding", 20), at("holding", 22)])
    assert [q[1:] for q in device.requests] == [(20, 1), (22, 1)]
    # 21 is asked for: it alone is refused, and left alone for a while
    three = [at("holding", a) for a in (20, 21, 22)]
    got = await r.read(three)
    assert [got[t] is None for t in three] == [False, True, False]
    device.requests.clear()
    await r.read(three)
    assert [q[1:] for q in device.requests] == [(20, 1), (22, 1)]
    device.put("holding", 21, 7)
    monkeypatch.setattr(modbus, "ASK_AGAIN", 0)
    assert (await r.read(three))[at("holding", 21)].value == (7,)
    await r.close()


async def test_a_device_that_refuses_everything_is_still_asked(device, profile):
    device.exception = 2
    r = reader(device, profile)
    await r.read([at("input", 0)])
    await r.read([at("input", 0)])
    assert len(device.requests) == 2
    await device.stop()
    with pytest.raises(BackendError):
        await r.read([at("input", 0)])


async def test_pause_also_after_a_refusal(device, profile):
    r = reader(device, profile)
    r.pause = 0.1
    device.exception = 2
    before = time.monotonic()
    await r.read([at("input", 0), at("input", 5), at("coil", 0)])
    assert time.monotonic() - before >= 0.3
    await r.close()


async def test_an_error_does_not_tell_the_address(device, profile):
    await device.stop()
    with pytest.raises(BackendError) as e:
        await reader(device, profile).read([at("input", 0)])
    assert "127.0.0.1" not in str(e.value) and str(device.port) not in str(e.value) and "ConnectionRefused" in str(e.value)


def absent_zone(device, profile):
    """100 addresses the profile describes and the device does not have, beside good ones."""
    profile["blocks"]["zone"] = {"codec": "weekly-hhmm@1", "owns": {"modbus": [{"table": "input", "from": 200, "to": 299}]}}
    return [at("input", 0), at("input", 5), *(at("input", a) for a in range(200, 300))]


async def test_a_missing_zone_is_searched_once(device, profile, monkeypatch):
    targets = absent_zone(device, profile)
    r = reader(device, profile)
    got = await r.read(targets)
    assert got[targets[0]] and len(r.refused) == 100
    device.requests.clear()
    device.exception = 6                                    # busy: what is known is not forgotten
    with pytest.raises(BackendError):
        await r.read(targets)
    device.exception = None
    await r.read(targets)
    await r.read([at("input", 200)])                        # a group refused as a whole does not touch the others
    await r.read(targets)
    assert len(device.requests) == 1 + 2 + 1 + 2
    monkeypatch.setattr(modbus, "ASK_AGAIN", 0)
    device.requests.clear()
    await r.read(targets)
    assert len(device.requests) <= 6                        # two good, then two halves of the zone and one address of each
    device.put("input", 200, *range(100))
    got = await r.read(targets)
    assert got[at("input", 250)].value == (50,) and not r.refused
    await r.close()


async def test_a_refusal_of_a_moment(device, profile):
    r = reader(device, profile)
    targets = [at("input", 0), at("input", 5)]
    await r.read(targets)
    device.exception = 2
    assert not any((await r.read(targets)).values())
    device.exception = None
    assert all((await r.read(targets)).values())
    word = device.words["input"].pop(5)                     # the same for one address among good ones
    assert (await r.read(targets))[targets[1]] is None
    device.put("input", 5, word)
    assert all((await r.read(targets)).values())            # not 15 minutes later
    await r.close()


@pytest.mark.parametrize("apart", [[], [60, 61]])           # with and without a sane range elsewhere
async def test_a_device_that_starts_with_the_bridge(device, profile, monkeypatch, apart):
    """It refuses everything for a moment: the good neighbours of a missing address must come back."""
    good = [*range(30, 35), *range(36, 41), *apart]
    profile["blocks"]["zone"] = {"codec": "weekly-hhmm@1", "owns": {"modbus": [{"table": "input", "from": 30, "to": 61}]}}
    device.words["input"] = {a: a for a in good}
    targets = [at("input", a) for a in (*range(30, 41), *apart)]
    r = reader(device, profile)
    device.exception = 2
    await r.read(targets)
    device.exception = None
    monkeypatch.setattr(modbus, "ASK_AGAIN", 0)
    for _ in range(4):
        got = await r.read(targets)
    assert [t.address for t in targets if got[t] is None] == [35]
    await r.close()
