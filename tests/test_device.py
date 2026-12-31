import datetime
import json
import struct

import pytest
from fieldbus_guard import BackendError

from fieldbus2mqtt.bridge import Bridge
from fieldbus2mqtt.config import ConfigError, load
from fieldbus2mqtt.device import clock_payload, weekly_payload


def one(path):
    return Bridge(load(path, {})).readers["demo"]


async def test_state_and_settings(device, setup):
    r = one(setup({"demo": device.port}))
    state = (await r.read_group("state"))["state"]
    assert {k: v for k, v in state.items() if k[0] != "_"} == {
        "mode": "auto", "supply_temperature": 18.5, "faults": {"fire": False, "filter": False}}
    assert state["_run"] == r.run and datetime.datetime.fromisoformat(state["_updated"]).tzinfo
    settings = (await r.read_group("settings"))["settings"]
    assert settings["supply_setpoint"] == 20 and settings["supply_airflow"] == 1500 and settings["night_limit"] == 18
    assert settings["acknowledge"] is False and "mode" not in settings and "service_stop" not in settings


async def test_absent_zero_unknown(device, setup, profile):
    device.put("input", 0, 32767)
    device.put("holding", 20, 9)
    device.put("holding", 12, *struct.unpack(">HH", struct.pack(">f", float("nan"))))
    r = one(setup({"demo": device.port}))
    state = (await r.read_group("state"))["state"]
    assert state["supply_temperature"] is None          # no sensor
    assert state["mode"] == 9                           # a code out of the list, as it is
    assert "supply_airflow" not in (await r.read_group("settings"))["settings"]
    device.put("input", 0, 0)
    assert (await r.read_group("state"))["state"]["supply_temperature"] == 0     # a true zero
    profile["points"]["supply_temperature"]["access"]["modbus"]["zero_may_be_absent"] = True
    r = one(setup({"demo": device.port}, profile=profile))
    assert (await r.read_group("state"))["state"]["supply_temperature"] is None


async def test_faults(device, setup):
    r = one(setup({"demo": device.port}))
    device.put("input", 5, 1 | 64)
    f = (await r.read_group("faults"))["faults"]
    assert f["active"] == [{"code": "faults.fire"}] and f["unknown"] == [{"code": "faults", "bits": 64}] and f["unread"] == 0


async def test_secret_and_variant_are_not_read(device, setup, profile):
    path = setup({"demo": device.port}, profile=profile)
    path.with_name("site.json").write_text(path.with_name("site.json").read_text().replace('"variants": ["heater"], ', ""))
    r = one(path)
    assert "heater" not in r.settings
    profile["points"]["service_stop"]["secret"] = True
    with pytest.raises(ConfigError, match="service_stop cannot be read"):
        one(setup({"demo": device.port}, profile=profile, device='state = ["service_stop"]'))


async def test_schedules(device, setup):
    r = one(setup({"demo": device.port}))
    p = (await r.read_group("schedules"))["program/operation"]
    assert p["days"] == {"1": ["07:30-11:00", "14:00-17:00"], **{str(i): [] for i in range(2, 8)}} and p["holiday"] == []
    device.put("holding", 100, 2575)
    p = (await r.read_group("schedules"))["program/operation"]
    assert p["days"] is None and p["holiday"] is None and p["raw"][:4] == [2575, 1100, 1400, 1700]
    device.put("holding", 100, 65535)
    assert (await r.read_group("schedules"))["program/operation"]["raw"][0] == 65535


@pytest.mark.parametrize("slots", [(0, 0, 1400, 1700), (800, 800, 1400, 1700)])
async def test_raw_words_tell_apart_what_the_decoded_form_does_not(device, setup, slots):
    device.put("holding", 100, *slots)
    p = (await one(setup({"demo": device.port})).read_group("schedules"))["program/operation"]
    assert p["days"]["1"] == ["14:00-17:00"] and p["raw"] == [*slots, *[0] * 28]


async def test_raw_words_of_each_channel(device, setup, profile):
    b = profile["blocks"]["schedule"]
    b["params"]["channels"], b["params"]["base"] = ["low", "high"], 200
    b["owns"]["modbus"] = [{"table": "holding", "from": 200, "to": 263}]
    device.put("holding", 200, *range(64))
    got = await one(setup({"demo": device.port}, profile=profile)).read_group("schedules")
    assert got["program/low"]["raw"] == [*range(32)] and got["program/high"]["raw"] == [*range(32, 64)]


async def test_raw_words_of_the_periods_and_the_clock(device, setup, profile):
    profile["blocks"]["holidays"] = {
        "label": {"en": "Holidays"}, "codec": "periods-mmdd@1", "access": "read",
        "params": {"base": 140, "periods": 3, "empty": 101}, "owns": {"modbus": [{"table": "holding", "from": 140, "to": 145}]}}
    profile["blocks"]["clock"] = {
        "label": {"en": "Clock"}, "codec": "clock-7words@1", "access": "read",
        "params": {"base": 132, "timezone": "Europe/Paris"}, "owns": {"modbus": [{"table": "holding", "from": 132, "to": 138}]}}
    device.put("holding", 132, 15, 8, 6, 5, 31, 1, 26)
    device.put("holding", 140, 101, 101, 505, 512, 101, 101)
    r = one(setup({"demo": device.port}, profile=profile))
    got = await r.read_group("schedules")
    assert got["periods/holidays"]["periods"] == [["05-05", "05-12"]]
    assert got["periods/holidays"]["raw"] == [101, 101, 505, 512, 101, 101]
    assert got["clock"]["raw"] == [15, 8, 6, 5, 31, 1, 26]
    device.put("holding", 136, 99)                  # a day that does not exist, and a month that does not either
    device.put("holding", 142, 1399)
    got = await r.read_group("schedules")
    assert got["clock"]["device_time"] is None and got["clock"]["raw"][4] == 99
    assert got["periods/holidays"]["periods"] is None and got["periods/holidays"]["raw"][2] == 1399
    for address in (133, 142):                      # a word the device does not give: no list with a hole in it
        del device.words["holding"][address]
    got = await r.read_group("schedules")
    assert got["clock"]["raw"] is None and got["periods/holidays"] | {"_updated": 0, "_run": 0} == {
        "periods": None, "raw": None, "_updated": 0, "_run": 0}
    assert got["program/operation"]["raw"][:4] == [730, 1100, 1400, 1700]


async def test_raw_words_of_blocks_whose_names_begin_alike(device, setup, profile):
    for bid, base in (("holidays", 140), ("holidays2", 150)):
        profile["blocks"][bid] = {
            "label": {"en": bid}, "codec": "periods-mmdd@1", "access": "read",
            "params": {"base": base, "periods": 1, "empty": 101},
            "owns": {"modbus": [{"table": "holding", "from": base, "to": base + 1}]}}
    device.put("holding", 140, 505, 512)
    device.put("holding", 150, 607, 609)
    got = await one(setup({"demo": device.port}, profile=profile)).read_group("schedules")
    assert got["periods/holidays"]["raw"] == [505, 512] and got["periods/holidays2"]["raw"] == [607, 609]


def test_days_must_start_on_monday(setup, profile):
    q = profile["blocks"]["schedule"]["params"]
    q["days"] = ["7", "1", "2", "3", "4", "5", "6", "holiday"]
    with pytest.raises(ConfigError, match="Monday"):
        one(setup({"demo": 1}, profile=profile))


def test_weekly_payload_drops_an_empty_slot():
    assert weekly_payload(["1"], {"1": [["08:00", "08:00"], ["09:00", "10:00"]]})["days"]["1"] == ["09:00-10:00"]


def test_clock():
    at = datetime.datetime(2026, 1, 31, 7, 14, 40, tzinfo=datetime.UTC)
    assert clock_payload((15, 8, 6, 5, 31, 1, 26), "Europe/Paris", at) == {"device_time": "2026-01-31T08:15", "offset_s": 60}
    assert clock_payload((15, 8, 6, 5, 31, 2, 26), "Europe/Paris", at)["device_time"] is None
    assert clock_payload(None, "Europe/Paris", at)["offset_s"] is None


def alarm_profile(profile):
    """Three alarms: status in input 40..42, points in discrete 50..52."""
    for i in range(3):
        profile["points"][f"alarm_{i}"] = {
            "label": {"en": f"Alarm {i}"}, "type": "number", "kind": "state", "unit": "", "decimals": 0, "group": "faults",
            "vendor_codes": [{"code": f"A{i}", "source": "manual"}],
            "access": {"modbus": {"table": "input", "address": 40 + i, "encoding": "u16"}}}
        profile["points"][f"alarm_point_{i}"] = {
            "label": {"en": f"Alarm point {i}"}, "type": "boolean", "kind": "state", "group": "faults",
            "access": {"modbus": {"table": "discrete", "address": 50 + i, "encoding": "bit"}}}
    profile["blocks"]["alarms"] = {
        "label": {"en": "Alarms"}, "codec": "regin-alarms@1", "access": "read",
        "params": {"point_offset": 10, "states": {"1": "a", "2": "b", "3": "c", "5": "d", "7": "e"}},
        "owns": {"modbus": [{"table": "input", "from": 40, "to": 42}, {"table": "discrete", "from": 50, "to": 52}]}}
    return profile


async def test_alarms(device, setup, profile):
    r = one(setup({"demo": device.port}, profile=alarm_profile(profile)))
    device.put("discrete", 50, 1, 0, 0)
    device.put("input", 40, 7, 7, 5)
    f = (await r.read_group("faults"))["faults"]
    assert f["active"] == [{"code": "A0"}] and f["without_class"] == [{"code": "A1"}] and f["returned"] == [{"code": "A2"}]
    device.put("input", 40, 1, 3, 9)
    f = (await r.read_group("faults"))["faults"]
    assert f["active"] == [] and f["acknowledged"] == [{"code": "A1"}] and f["unknown"] == [{"code": "A2", "status": 9}]


async def test_an_alarm_that_cannot_be_read_is_not_silence(device, setup, profile):
    path = setup({"demo": device.port}, profile=alarm_profile(profile))
    r = one(path)
    device.put("discrete", 50, 0, 0, 0)
    f = (await r.read_group("faults"))["faults"]            # the statuses are not there
    assert "active" not in f and f["unread"] == 3
    device.put("input", 40, 7, 1, 1)
    device.words["discrete"].clear()
    r = one(path)                                           # the first one leaves refused addresses alone for a while
    f = (await r.read_group("faults"))["faults"]            # the points are not there: shown as active
    assert f["active"] == [{"code": "A0"}]


async def test_everything_refused_is_a_failure(device, setup):
    r = one(setup({"demo": device.port}))
    device.exception = 2
    with pytest.raises(BackendError):
        await r.read_group("state")


@pytest.mark.parametrize("change, message", [
    (("[bridge]", "[bridge]\nwrites = true"), "unknown key"),
    (("[mqtt]", '[mqtt]\npassword = "x"'), "FIELDBUS2MQTT_PASSWORD|unknown key"),
    (("[devices.demo]", "[devices.demo]\nstate = ['nothing']"), "no point"),
    (("[devices.demo]", "[devices.demo]\ncadence_s = {state = 1}"), "not between"),
    (("[devices.demo]", "[devices.bridge]"), "name"),
    (('site = "site.json"', 'site = "none.json"'), "none.json"),
    (("[bridge]", '[bridge]\nbase_topic = "a/#"'), "base_topic"),
    (("[mqtt]", "[mqtt]\nclient_id = 5"), "client_id"),
    (("[mqtt]", "[mqtt]\nusername = 5"), "username"),
    (("[devices.demo]", "[devices.demo]\nlabel = 5"), "label"),
    (("[devices.demo]", "[devices.demo]\nunits = 5"), "units"),
])
def test_configuration_refused(setup, change, message):
    path = setup({"demo": 1})
    path.write_text(path.read_text().replace(*change))
    with pytest.raises(ConfigError, match=message):
        one(path)


def test_profile_changed_after_the_site_was_declared(setup):
    path = setup({"demo": 1})
    p = path.with_name("profile.json")
    p.write_bytes(p.read_bytes() + b"\n")
    with pytest.raises(ConfigError, match="fingerprint"):
        one(path)


def test_client_id_follows_the_base_topic(setup):
    path = setup({"demo": 1}, bridge='base_topic = "a/b"')
    assert load(path, {}).broker.client_id == "fieldbus2mqtt-a-b"


async def test_a_fault_without_a_value_is_not_silence(device, setup, profile):
    profile["points"]["faults"]["access"]["modbus"]["absent"] = [65535]
    device.put("input", 5, 65535)
    f = (await one(setup({"demo": device.port}, profile=profile)).read_group("faults"))["faults"]
    assert "active" not in f and f["unread"] == 1


def test_a_fault_out_of_reach_is_told(setup, profile):
    profile["points"]["far"] = {**profile["points"]["faults"], "access": {"exoline": {"signal": "Demo.Far"}}}
    profile["faults"].append({"point": "far"})
    b = Bridge(load(setup({"demo": 1}, profile=profile), {}))
    assert b.info()["devices"]["demo"]["unwatched_faults"] == ["far"]
    profile["points"]["far"]["variant"] = "heater"          # an option that is not there has no fault to watch
    path = setup({"demo": 1}, profile=profile)
    path.with_name("site.json").write_text(path.with_name("site.json").read_text().replace('"variants": ["heater"], ', ""))
    assert one(path).unwatched == []


def test_a_number_is_no_fault(setup, profile):
    profile["faults"].append({"point": "supply_temperature"})
    with pytest.raises(ConfigError, match="nothing says which one"):
        one(setup({"demo": 1}, profile=profile))


@pytest.mark.parametrize("name", ["fan/+", "a#", "", "a b"])
def test_channel_name_that_makes_no_topic(setup, profile, name):
    profile["blocks"]["schedule"]["params"]["channels"] = [name]
    with pytest.raises(ConfigError):
        one(setup({"demo": 1}, profile=profile))


def test_a_target_longer_than_a_request(setup, profile):
    profile["channels"]["modbus"]["max_per_request"] = 1
    with pytest.raises(ConfigError, match="one request reads 1"):
        one(setup({"demo": 1}, profile=profile))


async def test_alarm_of_a_variant_that_is_not_there(device, setup, profile):
    alarm_profile(profile)["points"]["alarm_0"]["variant"] = "heater"
    path = setup({"demo": device.port}, profile=profile)
    assert len(one(path).alarms) == 3
    path.with_name("site.json").write_text(path.with_name("site.json").read_text().replace('"variants": ["heater"], ', ""))
    assert set(one(path).alarms) == {"alarm_1", "alarm_2"}


@pytest.mark.parametrize("at, words, offset", [
    ((2027, 3, 28, 0, 59), (1, 3, 7, 12, 28, 3, 27), 120),      # already in summer time, two minutes ahead
    ((2027, 3, 28, 1, 0), (59, 1, 7, 12, 28, 3, 27), -60),      # not yet
    ((2027, 10, 31, 0, 59), (1, 2, 7, 43, 31, 10, 27), 120),
    ((2027, 3, 28, 1, 30), (30, 2, 7, 12, 28, 3, 27), -3600),   # a device that does not change its hour
    ((2027, 3, 28, 0, 59), (0, 2, 7, 12, 28, 3, 27), 60),
])
def test_clock_when_the_hour_changes(at, words, offset):
    at = datetime.datetime(*at, tzinfo=datetime.UTC)
    assert clock_payload(words, "Europe/Paris", at)["offset_s"] == offset


def second_block(profile, block, channel):
    other = json.loads(json.dumps(profile["blocks"]["schedule"]))
    other["params"] |= {"channels": [channel], "base": 200}
    other["owns"] = {"modbus": [{"table": "holding", "from": 200, "to": 231}]}
    profile["blocks"][block] = other


def test_topics_of_two_schedules(setup, profile):
    second_block(profile, "other", "operation")
    assert {"program/schedule.operation", "program/other.operation"} <= set(one(setup({"demo": 1}, profile=profile)).topics())
    profile["blocks"].pop("other")
    profile["blocks"]["schedule"]["params"]["channels"] = ["b.c"]
    second_block(profile, "schedule.b", "c")
    with pytest.raises(ConfigError, match="same topic"):
        one(setup({"demo": 1}, profile=profile))


async def test_what_belongs_together_is_read_together(device, setup, profile):
    profile["channels"]["modbus"]["max_per_request"] = 10
    profile["blocks"]["clock"] = {
        "label": {"en": "Clock"}, "codec": "clock-7words@1", "access": "read",
        "params": {"base": 132, "timezone": "Europe/Paris"}, "owns": {"modbus": [{"table": "holding", "from": 132, "to": 138}]}}
    device.put("holding", 132, 15, 8, 6, 5, 31, 1, 26)
    got = await one(setup({"demo": device.port}, profile=profile)).read_group("schedules")
    assert got["clock"]["device_time"] == "2026-01-31T08:15"
    asked = [q[1:] for q in device.requests]
    assert (132, 7) in asked and all((a - 100) % 4 == 0 and n % 4 == 0 for a, n in asked if a < 132)


def test_account_of_the_broker_from_the_environment(setup):
    path = setup({"demo": 1})
    path.write_text(path.read_text().replace("[mqtt]", '[mqtt]\nusername = "file"'))
    given = {"FIELDBUS2MQTT_USERNAME": "supervisor", "FIELDBUS2MQTT_PASSWORD": "x"}
    assert [(load(path, e).broker.username, load(path, e).broker.password) for e in (given, {})] == [("supervisor", "x"), ("file", None)]
