"""Starts the bridge in a container.

Under a Home Assistant Supervisor, the account of the broker comes from the Supervisor (`services: mqtt:need`), so that no
password has to be typed or stored. Without one (plain Docker), the bridge starts with the environment it was given.
"""
from __future__ import annotations

import http.client
import json
import logging
import os
import signal
import socket
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from fieldbus2mqtt.bridge import Bridge
from fieldbus2mqtt.config import PASSWORD_VARIABLE, USERNAME_VARIABLE, Broker, ConfigError, load

CONFIG = Path("/config/fieldbus2mqtt.toml")
SERVICE = "/services/mqtt"
SOCKET = "SUPERVISOR_SOCKET"
TOKENS = ("SUPERVISOR_TOKEN", "HASSIO_TOKEN")
WAIT = (2.0, 60.0)
_LOGGER = logging.getLogger("fieldbus2mqtt.run")


class NotYet(Exception):
    """The Supervisor has no broker to offer for now."""


class _Unix(http.client.HTTPConnection):
    def __init__(self, path: str) -> None:
        super().__init__("localhost", timeout=10)
        self._path = path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._path)


def ask(token: str, path: str, host: str = "supervisor") -> dict[str, Any]:
    """By the socket of the add-on when there is one (it needs no token), or else over TCP, which the Supervisor will drop."""
    unix = bool(path) and (Path(path).exists() or not token)
    link = _Unix(path) if unix else http.client.HTTPConnection(host, timeout=10)
    try:
        link.request("GET", SERVICE, headers={} if unix else {"Authorization": f"Bearer {token}"})
        answer = link.getresponse()
        body = answer.read()
        if answer.status != 200:
            raise NotYet(f"the Supervisor answers {answer.status}")
        data = json.loads(body).get("data")
    except (OSError, ValueError, AttributeError, http.client.HTTPException) as e:
        raise NotYet(f"no usable answer from the Supervisor ({type(e).__name__})") from None
    finally:
        link.close()
    # never show the content: it carries the password
    if not isinstance(data, dict) or not data.get("host") or not data.get("username") or not data.get("password"):
        raise NotYet("the Supervisor offers no broker with an account")
    return data


def wait_for(token: str, path: str, sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    wait, said = WAIT[0], None
    while True:
        try:
            return ask(token, path)
        except NotYet as e:
            if str(e) != said:
                said = str(e)
                _LOGGER.warning("Waiting for the broker: %s. Is the broker add-on installed and started?", e)
        sleep(wait)
        wait = min(wait * 2, WAIT[1])


def account(broker: Broker, service: Mapping[str, Any]) -> dict[str, str]:
    """The account, only for the broker it belongs to: it is never sent to another host."""
    try:
        there = (str(service["host"]), int(service.get("port") or 1883))
    except (TypeError, ValueError):
        raise ConfigError("the Supervisor gives a port that is no number") from None
    if (broker.host, broker.port) != there:
        raise ConfigError(f"mqtt: the file names {broker.host}:{broker.port}, the Supervisor offers {there[0]}:{there[1]}")
    if service.get("ssl"):
        raise ConfigError("mqtt: the Supervisor asks for TLS, which this version does not do")
    return {USERNAME_VARIABLE: str(service["username"]), PASSWORD_VARIABLE: str(service["password"])}


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))      # stopped while waiting: not a failure
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else CONFIG
    environ = dict(os.environ)
    token = next((t for t in [environ.pop(name, "") for name in TOKENS] if t), "")
    unix = environ.pop(SOCKET, "")
    try:
        Bridge(load(path))                  # profile, site, points: refused here, before anything is contacted
        if token or unix:
            service = wait_for(token, unix)
            environ.update(account(load(path).broker, service))     # read again: the wait may have been long
    except ConfigError as e:
        _LOGGER.error("Configuration refused: %s", e)
        return 2
    # the bridge takes the place of this process, and receives the signals
    os.execve(sys.executable, [sys.executable, "-m", "fieldbus2mqtt", str(path)], environ)


if __name__ == "__main__":
    sys.exit(main())
