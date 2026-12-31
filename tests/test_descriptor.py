import json

from test_device import alarm_profile

from fieldbus2mqtt import descriptor
from fieldbus2mqtt.bridge import Bridge
from fieldbus2mqtt.config import load


def follow(payload, pointer):
    for token in pointer.split("/")[1:]:
        payload = payload[token.replace("~1", "/").replace("~0", "~")]
    return payload


async def test_every_binding_leads_to_a_value(device, setup, profile):
    device.put("discrete", 50, 0, 0, 0)
    device.put("input", 40, 1, 1, 1)
    b = Bridge(load(setup({"demo": device.port}, profile=alarm_profile(profile)), {}))
    doc = descriptor.build(list(b.readers.values()), b.base)
    messages = {}
    r = b.readers["demo"]
    for g in r.groups:
        messages |= {f"fieldbus/demo/{t}": m for t, m in (await r.read_group(g)).items()}
    assert set(messages) == {f"fieldbus/demo/{t}" for t in r.topics()}
    for p in doc["parameters"].values():
        for f in p["fields"]:
            value = follow(messages[p["read"]["topic"]], f.get("key", p["read"]["key"]))
            if "value_labels" in f:
                assert json.dumps(value).strip('"') in f["value_labels"]
    assert all("days" in messages[p["read"]["topic"]] for p in doc["programs"])
    active = doc["faults"][0]["active"]
    assert follow(messages[active["topic"]], active["key"]) == []
    assert {"A0", "faults.fire"} <= {c["code"] for c in doc["faults"][0]["catalogue"]}


def test_nothing_is_open(setup):
    b = Bridge(load(setup({"demo": 1, "other": 1}), {}))
    doc = descriptor.build(list(b.readers.values()), b.base)
    text = json.dumps(doc)
    assert '"open"' not in text and '"write"' not in text and "/set" not in text.replace("/settings", "")
    states = {k: p["write_state"] for k, p in doc["parameters"].items() if p["kind"] == "setting"}
    assert states["demo/supply_setpoint"] == "closed_here" and states["demo/night_limit"] == "unproven"
    assert len(doc["regulations"]) == 2 and doc["devices"][1]["id"] == "other"


def build(setup, profile):
    b = Bridge(load(setup({"demo": 1}, profile=profile), {}))
    return descriptor.build(list(b.readers.values()), b.base)


def test_several_loops(setup, profile):
    loop = {"kind": "ventilation", "label": {"en": "Other"}, "setpoint": "night_limit",
            "actuators": [{"role": "modulation", "point": "faults"}, {"role": "modulation", "point": "extract_airflow"}]}
    profile["loops"]["other"] = loop
    first, second = build(setup, profile)["regulations"]
    assert first["programs"] == ["demo/schedule/operation"] and second["programs"] == []
    assert "demo/night_limit" not in first["parameters"] and "demo/night_limit" in second["parameters"]
    # a word of flags is not one value
    assert [a["parameter"] for a in second["loop"]["actuators"]] == ["demo/extract_airflow"]


def test_code_without_a_source(setup, profile):
    profile["points"]["mode"]["vendor_codes"] = [{"code": "P1"}]
    assert build(setup, profile)["parameters"]["demo/mode"]["vendor_codes"] == [{"code": "P1"}]


def test_what_nothing_can_write(setup, profile):
    profile["points"]["shown"] = {**profile["points"]["supply_temperature"], "kind": "setting", "access": {
        "modbus": profile["points"]["supply_temperature"]["access"]["modbus"]}}
    profile["views"]["settings"] = ["shown"]
    block = profile["blocks"]["schedule"]
    block["access"] = "read"
    for k in ("limits", "write", "wear", "min_interval_s", "category", "revert", "steps", "note"):
        block.pop(k, None)
    doc = build(setup, profile)
    assert doc["parameters"]["demo/shown"]["write_state"] == "read_only"
    assert doc["programs"][0]["write_state"] == "unproven"


def test_a_loop_that_cannot_be_read_gives_nothing_to_the_other(setup, profile):
    profile["points"]["far"] = {**profile["points"]["night_limit"], "access": {"exoline": {"signal": "Demo.Far"}}}
    profile["loops"]["other"] = {"kind": "heating_circuit", "label": {"en": "Other"}, "setpoint": "far"}
    first, = build(setup, profile)["regulations"]
    assert set(first["parameters"]) == {"demo/supply_temperature", "demo/supply_setpoint"} and first["faults"] == []


def test_a_single_loop_has_the_schedule_even_if_it_does_not_name_it(setup, profile):
    profile["loops"]["ventilation"].pop("blocks")
    profile["loops"]["ventilation"]["measured"] = "faults"
    first, = build(setup, profile)["regulations"]
    assert first["programs"] == ["demo/schedule/operation"] and first["loop"]["measured"] is None


def test_two_loops_share_a_schedule_and_a_point(setup, profile):
    profile["loops"]["other"] = {**profile["loops"]["ventilation"], "label": {"en": "Other"}}
    for r in build(setup, profile)["regulations"]:
        assert r["programs"] == ["demo/schedule/operation"] and "demo/supply_temperature" in r["parameters"]
