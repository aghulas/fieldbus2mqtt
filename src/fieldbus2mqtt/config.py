"""Configuration of the bridge: a TOML file. Passwords never live in it."""
from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PASSWORD_VARIABLE = "FIELDBUS2MQTT_PASSWORD"
USERNAME_VARIABLE = "FIELDBUS2MQTT_USERNAME"      # wins over the file: a supervisor hands out both together
GROUPS = ("state", "faults", "settings", "schedules")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Broker:
    host: str
    port: int = 1883
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    client_id: str = "fieldbus2mqtt"


@dataclass(frozen=True)
class Device:
    name: str
    profile: Path
    label: str | None = None
    state: tuple[str, ...] = ()             # points added to the view of the profile
    settings: tuple[str, ...] = ()
    units: Mapping[str, str] = field(default_factory=dict)
    cadence: Mapping[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class Config:
    broker: Broker
    site: Path
    devices: tuple[Device, ...]
    base_topic: str = "fieldbus"
    timeout_s: float = 5.0
    pause_ms: float = 50.0
    offline_after: int = 3


DEFAULT_CADENCE = {"state": 60.0, "faults": 60.0, "settings": 300.0, "schedules": 900.0}
MIN_CADENCE = 10.0


def _table(value: Any, where: str, allowed: set[str], required: set[str] = frozenset()) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ConfigError(f"{where}: a table is expected")
    if unknown := sorted(set(value) - allowed):
        raise ConfigError(f"{where}: unknown key {', '.join(unknown)}")
    if missing := sorted(required - set(value)):
        raise ConfigError(f"{where}: missing {', '.join(missing)}")
    return value


def _is(value: Any, kind: type | tuple[type, ...], where: str) -> Any:
    if not isinstance(value, kind) or isinstance(value, bool):
        raise ConfigError(f"{where}: invalid value {value!r}")
    return value


def _number(value: Any, low: float, high: float, where: str) -> float:
    if not low <= _is(value, (int, float), where) <= high:
        raise ConfigError(f"{where}: {value!r} is not between {low:g} and {high:g}")
    return float(value)


def _text(table: Mapping[str, Any], key: str, where: str) -> str | None:
    return _is(table[key], str, f"{where}.{key}") if key in table else None


def _names(value: Any, where: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise ConfigError(f"{where}: a list of names is expected")
    return tuple(value)


def load(path: Path, environ: Mapping[str, str] = os.environ) -> Config:
    try:
        doc = tomllib.loads(path.read_text("utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
        raise ConfigError(f"{path}: {e}") from e
    here = path.resolve().parent
    _table(doc, "configuration", {"mqtt", "bridge", "devices"}, {"mqtt", "bridge", "devices"})
    m = _table(doc["mqtt"], "mqtt", {"host", "port", "username", "client_id"}, {"host"})
    if "password" in doc["mqtt"]:
        raise ConfigError(f"mqtt: the password goes in the variable {PASSWORD_VARIABLE}")
    b = _table(doc["bridge"], "bridge", {"site", "base_topic", "timeout_s", "pause_ms", "offline_after"}, {"site"})
    base = _is(b.get("base_topic", "fieldbus"), str, "bridge.base_topic")
    if not re.fullmatch(r"[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*", base):
        raise ConfigError(f"bridge.base_topic: invalid value {base!r}")
    # two clients with the same identifier throw each other out: by default it follows the base topic
    client_id = _is(m.get("client_id", f"fieldbus2mqtt-{base.replace('/', '-')}"), str, "mqtt.client_id")
    if not client_id:
        raise ConfigError("mqtt.client_id: empty")
    broker = Broker(_is(m["host"], str, "mqtt.host"), int(_number(m.get("port", 1883), 1, 65535, "mqtt.port")),
                    environ.get(USERNAME_VARIABLE) or _text(m, "username", "mqtt"),
                    environ.get(PASSWORD_VARIABLE) or None, client_id)
    devices = []
    if not isinstance(doc["devices"], dict) or not doc["devices"]:
        raise ConfigError("devices: at least one is expected")
    for name, d in doc["devices"].items():
        where = f"devices.{name}"
        if name == "bridge":
            raise ConfigError(f"{where}: this name is the one of the topics of the bridge")
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", name):
            raise ConfigError(f"{where}: invalid name")
        _table(d, where, {"profile", "label", "state", "settings", "units", "cadence_s"}, {"profile"})
        cadence = _table(d.get("cadence_s", {}), f"{where}.cadence_s", set(GROUPS))
        units = d.get("units", {})
        if not isinstance(units, dict):
            raise ConfigError(f"{where}.units: a table is expected")
        devices.append(Device(
            name, here / _is(d["profile"], str, f"{where}.profile"), _text(d, "label", where),
            _names(d.get("state", []), f"{where}.state"), _names(d.get("settings", []), f"{where}.settings"),
            {k: _is(v, str, f"{where}.units.{k}") for k, v in units.items()},
            {**DEFAULT_CADENCE, **{k: _number(v, MIN_CADENCE, 86400, f"{where}.cadence_s.{k}") for k, v in cadence.items()}}))
    return Config(broker, here / _is(b["site"], str, "bridge.site"), tuple(devices), base,
                  _number(b.get("timeout_s", 5), 0.1, 60, "bridge.timeout_s"),
                  _number(b.get("pause_ms", 50), 0, 5000, "bridge.pause_ms"),
                  int(_number(b.get("offline_after", 3), 1, 100, "bridge.offline_after")))
