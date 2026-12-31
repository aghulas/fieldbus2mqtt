"""The regulation descriptor (format of ``weishaupt2mqtt``, version 1), built from the profile and what is really read.

This bridge writes nothing, so no ``write`` binding ever appears here, and no ``write_state`` is ``open``.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from . import __version__
from .device import DeviceReader, loop_points

BOOLEAN = {"true": {"en": "yes", "fr": "oui"}, "false": {"en": "no", "fr": "non"}}


def pointer(key: str) -> str:
    return "/" + key.replace("~", "~0").replace("/", "~1")


def write_state(profile: Mapping[str, Any], pid: str) -> str:
    right = profile["writes"].get(pid)
    access = profile["points"][pid]["access"]
    if right is None and set(access) == {"modbus"} and access["modbus"]["table"] in ("input", "discrete"):
        return "read_only"          # nothing in Modbus writes these tables
    if right is None or right.get("unbounded", {}).get("status") == "to_decide":
        return "unproven"           # also a point the profile forbids: it could be written, and nobody vouches for it
    return "closed_here"


def build(readers: Sequence[DeviceReader], base: str) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "schema": 1,
        "bridge": {"name": "fieldbus2mqtt", "version": __version__, "access_levels": "enforced"},
        "languages": [], "devices": [], "regulations": [], "parameters": {}, "programs": [], "groups": [], "faults": [],
    }
    for r in readers:
        _device(doc, r, f"{base}/{r.options.name}")
    for key in ("programs", "groups", "faults"):
        if not doc[key]:
            del doc[key]
    doc["languages"] = sorted(_languages(doc)) or ["en"]
    return doc


def _device(doc: dict[str, Any], r: DeviceReader, topic: str) -> None:
    name, profile, equipment = r.options.name, r.equipment.profile, r.equipment
    label = {lang: r.options.label or equipment.declaration.get("label") or text for lang, text in profile["label"].items()}
    doc["devices"].append({"id": name, "label": label, "vendor": profile["vendor"]})
    cadence = {g: int(c) if c == int(c) else c for g, c in r.options.cadence.items()}
    keys = {pid: f"{name}/{pid}" for pid in (*r.state, *r.settings)}
    loops = {lid: loop for lid, loop in profile.get("loops", {}).items()
             if any(p in keys for p in loop_points(loop))}
    alone = next(iter(loops), None) if len(profile.get("loops", {})) == 1 else None
    owner = {}
    for lid, loop in loops.items():
        # with one loop, all the parameters are about it; with several, only those it names
        for pid in keys if alone else loop_points(loop):
            owner.setdefault(pid, f"{name}/{lid}")
    groups = []
    for pid, key in keys.items():
        p = r.points[pid]
        group = "state" if pid in r.state else "settings"
        fields = _fields(p, pid, r.options.units, profile["writes"].get(pid, {}))
        param = {"name": pid, "device": name, "label": p["label"], "kind": p["kind"],
                 "read": {"topic": f"{topic}/{group}", "key": pointer(pid), "cadence_s": cadence[group]}, "fields": fields}
        if len(fields) == 1 and "key" in fields[0]:
            param["read"]["key"] = fields[0]["key"]     # with one field, read.key is the value itself
        if pid in owner:
            param["regulation"] = owner[pid]
        if p.get("group"):
            param["group"] = f"{name}/{p['group']}"
            groups.append(p["group"])
        if p.get("vendor_codes"):
            param["vendor_codes"] = [
                {"code": c["code"], **({"source": profile["sources"][c["source"]]["title"]} if c.get("source") else {})}
                for c in p["vendor_codes"]]
        if p["kind"] == "setting":
            param["write_state"] = write_state(profile, pid)
        doc["parameters"][key] = param
    doc["groups"] += [{"id": f"{name}/{g}", "label": profile["groups"][g]} for g in dict.fromkeys(groups) if g in profile.get("groups", {})]
    programs, scheduled = [], list(r.program_topics().values()) if "schedules" in r.groups else []
    if "schedules" in r.groups:
        for t, (bid, channel) in r.program_topics().items():
            block = profile["blocks"][bid]
            loop_id = next((lid for lid, loop in loops.items() if bid in loop.get("blocks", [])), alone)
            programs.append({
                "id": f"{name}/{bid}/{channel}", "format": "weekly_intervals",
                "write_state": "closed_here" if block["access"] == "write" else "unproven",
                "label": {lang: f"{text} — {channel.replace('_', ' ')}" for lang, text in block["label"].items()},
                "constraints": {"max_intervals_per_day": block["params"]["slots"], "step_minutes": 1},
                "read": {"topic": f"{topic}/{t}", "cadence_s": cadence["schedules"]},
                **({"regulation": f"{name}/{loop_id}"} if loop_id else {})})
    doc["programs"] += programs
    faults = _faults(r, name, topic)
    doc["faults"] += faults
    for lid, loop in loops.items():
        # a loop names one value: a word of several flags is none
        single = {pid: key for pid, key in keys.items() if r.points[pid]["type"] != "flags"}
        point = {k: single.get(loop.get(k)) for k in ("setpoint", "setpoint_setting", "measured")}
        doc["regulations"].append({
            "id": f"{name}/{lid}", "device": name, "kind": loop["kind"], "label": loop["label"],
            "loop": {**point, "actuators": [{"role": a["role"], "parameter": single[a["point"]]}
                                            for a in loop.get("actuators", []) if a["point"] in single]},
            "cadence_s": cadence["settings" if loop.get("measured") in r.settings else "state"],
            "parameters": [k for pid, k in keys.items() if alone or pid in set(loop_points(loop))],
            "programs": [f"{name}/{bid}/{c}" for bid, c in scheduled if alone or bid in loop.get("blocks", [])],
            "faults": [f["id"] for f in faults] if alone else []})


def _fields(p: Mapping[str, Any], pid: str, units: Mapping[str, str], right: Mapping[str, Any]) -> list[dict[str, Any]]:
    if p["type"] == "flags":
        return [{"name": n, "key": pointer(pid) + pointer(n), "label": {lang: n for lang in p["label"]}, "value_labels": BOOLEAN}
                for n in p["flags"]]
    f: dict[str, Any] = {"name": "value"}
    if p["type"] == "enum":
        f["value_labels"] = p["values"]
    elif p["type"] == "boolean":
        f["value_labels"] = BOOLEAN
    elif p["type"] == "number":
        f["unit"] = units.get(p["unit"], p["unit"]) if p.get("unit") is not None else None
        if "step" in p:
            f["step"] = p["step"]
        if "limits" in right:
            f["min"], f["max"] = right["limits"]["min"], right["limits"]["max"]
    return [f]


def _faults(r: DeviceReader, name: str, topic: str) -> list[dict[str, Any]]:
    if "faults" not in r.groups:
        return []
    catalogue = [{"code": r.code(pid), "label": r.points[pid]["label"]} for pid in r.alarms]
    for f in r.equipment.profile.get("faults", []):
        p = r.points[f["point"]]
        if f["point"] not in r.fault_points:
            continue
        if p["type"] == "boolean":
            catalogue.append({"code": f["point"], "label": p["label"], "severity": "fault"})
            continue
        for n in p.get("flags") or p.get("values") or {}:
            if n not in f.get("ignore", []):
                text = p["values"][n] if p["type"] == "enum" else {lang: f"{t}: {n}" for lang, t in p["label"].items()}
                catalogue.append({"code": f"{f['point']}.{n}", "label": text,
                                  "severity": "fault" if n in f.get("critical", []) else "warning"})
    return [{"id": f"{name}/faults", "device": name, "catalogue": catalogue,
             "active": {"topic": f"{topic}/faults", "key": "/active"}}]


def _languages(x: Any) -> set[str]:
    if isinstance(x, Mapping):
        out = set(x["label"]) if isinstance(x.get("label"), Mapping) else set()
        for labels in (x.get("value_labels") or {}).values():
            out |= set(labels)
        return out.union(*map(_languages, x.values()))
    return set().union(*map(_languages, x)) if isinstance(x, list) else set()
