"""The start in a container: where the account of the broker comes from, and what it refuses."""
from __future__ import annotations

import importlib.util
import json
import signal
import socket
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from fieldbus2mqtt.config import Broker, ConfigError

spec = importlib.util.spec_from_file_location("container_run", Path(__file__).parent.parent / "docker" / "run.py")
run = importlib.util.module_from_spec(spec)
spec.loader.exec_module(run)

SECRET = "s3cret-of-the-broker"
SERVICE = {"host": "core-mosquitto", "port": 1883, "ssl": False, "username": "addons", "password": SECRET, "protocol": "3.1.1"}


class Unix(HTTPServer):
    address_family = socket.AF_UNIX

    def server_bind(self):
        self.socket.bind(self.server_address)
        self.server_name, self.server_port = "localhost", 0

    def get_request(self):
        return self.socket.accept()[0], ("", 0)


@pytest.fixture
def supervisor(monkeypatch):
    """Gives the answers one after the other, the last one for ever: over TCP, and on a socket."""
    answers: list[tuple[int, bytes]] = []
    seen: list[tuple[str, str | None]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(("unix" if isinstance(self.server, Unix) else "tcp", self.headers["Authorization"]))
            code, body = answers.pop(0) if len(answers) > 1 else answers[0]
            self.send_response(code)
            self.send_header("Content-Length", str(len(body.strip(b"~")) + body.count(b"~")))
            self.end_headers()
            self.wfile.write(body.strip(b"~"))              # each ~ is a byte announced and never sent

        def log_message(self, *a):
            pass

    with tempfile.TemporaryDirectory(dir="/tmp") as folder:     # the path of a socket is short
        servers = [HTTPServer(("127.0.0.1", 0), Handler), Unix(f"{folder}/s", Handler)]
        for s in servers:
            threading.Thread(target=s.serve_forever, daemon=True).start()
        monkeypatch.setattr(run.ask, "__defaults__", (f"127.0.0.1:{servers[0].server_port}",))
        yield answers, seen, f"{folder}/s"
        for s in servers:
            s.shutdown()
            s.server_close()


def ok(**change) -> tuple[int, bytes]:
    return 200, json.dumps({"result": "ok", "data": {**SERVICE, **change}}).encode()


def test_waits_for_the_broker_and_never_shows_the_password(supervisor, caplog):
    answers, seen, _ = supervisor
    refused = (400, json.dumps({"result": "error", "message": "Service not enabled"}).encode())
    answers += [refused, refused, (200, b"not json"), (200, b"[]"), (200, b'{"data": {}}'), ok(username=""), (200, b"{~~~"), ok()]
    waits: list[float] = []
    assert run.wait_for("token", "", waits.append) == SERVICE
    assert waits == [2, 4, 8, 16, 32, 60, 60] and set(seen) == {("tcp", "Bearer token")}
    assert caplog.text.count("the Supervisor answers 400") == 1         # said once, not at each try
    assert "IncompleteRead" in caplog.text
    assert SECRET not in caplog.text and "token" not in caplog.text


def test_the_socket_first_and_without_the_token(supervisor):
    answers, seen, path = supervisor
    answers.append(ok())
    for token, where in (("t", path), ("", path), ("t", path + "-missing")):
        assert run.ask(token, where) == SERVICE
    assert seen == [("unix", None), ("unix", None), ("tcp", "Bearer t")]
    with pytest.raises(run.NotYet):
        run.ask("", path + "-missing")      # a Supervisor without a way in: waits, never starts without an account


def test_supervisor_not_there():
    with pytest.raises(run.NotYet):
        run.ask("token", "", "127.0.0.1:1")


def test_account_goes_to_the_broker_it_belongs_to_and_no_other():
    broker = Broker("core-mosquitto")
    assert run.account(broker, SERVICE) == {"FIELDBUS2MQTT_USERNAME": "addons", "FIELDBUS2MQTT_PASSWORD": SECRET}
    for b, s in ((Broker("elsewhere"), SERVICE), (Broker("core-mosquitto", 1884), SERVICE), (broker, {**SERVICE, "ssl": True}),
                 (broker, {**SERVICE, "port": "x"})):
        with pytest.raises(ConfigError) as e:
            run.account(b, s)
        assert SECRET not in str(e.value)


def started(monkeypatch, path, **environ):
    got = {}
    for name in ("SUPERVISOR_SOCKET", "SUPERVISOR_TOKEN", "HASSIO_TOKEN", "FIELDBUS2MQTT_USERNAME", "FIELDBUS2MQTT_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "argv", ["run.py", str(path)])
    monkeypatch.setattr(run.os, "execve", lambda exe, argv, env: got.update(argv=argv, env=env))
    before = signal.getsignal(signal.SIGTERM)
    try:
        return run.main(), got
    finally:
        signal.signal(signal.SIGTERM, before)


def test_the_bridge_gets_the_account_but_not_the_token(setup, monkeypatch):
    path = setup({"demo": 1})
    host = run.load(path).broker
    asked = []
    monkeypatch.setattr(run, "wait_for", lambda *how: asked.append(how) or {**SERVICE, "host": host.host, "port": host.port})
    _, got = started(monkeypatch, path, SUPERVISOR_TOKEN="t", HASSIO_TOKEN="t", SUPERVISOR_SOCKET="/s")
    assert got["argv"][1:] == ["-m", "fieldbus2mqtt", str(path)] and asked == [("t", "/s")]
    assert got["env"]["FIELDBUS2MQTT_USERNAME"] == "addons" and got["env"]["FIELDBUS2MQTT_PASSWORD"] == SECRET
    assert not {"SUPERVISOR_SOCKET", "SUPERVISOR_TOKEN", "HASSIO_TOKEN"} & set(got["env"])


def test_without_a_supervisor_the_environment_is_kept(setup, monkeypatch):
    _, got = started(monkeypatch, setup({"demo": 1}), FIELDBUS2MQTT_PASSWORD="mine")
    assert got["env"]["FIELDBUS2MQTT_PASSWORD"] == "mine"


def test_a_refused_configuration_starts_nothing_and_asks_nothing(setup, monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(run, "wait_for", lambda *how: pytest.fail("asked"))
    path = setup({"demo": 1})
    path.write_text(path.read_text() + "\n[surprise]\n")
    for p, word in ((path, "surprise"), (tmp_path / "missing.toml", "missing.toml")):
        code, got = started(monkeypatch, p, SUPERVISOR_TOKEN="t")
        assert code == 2 and not got and word in caplog.text


def test_a_file_changed_during_the_wait_does_not_get_the_account(setup, monkeypatch):
    path = setup({"demo": 1})
    here = run.load(path).broker

    def wait(*how):
        path.write_text(path.read_text().replace('host = "127.0.0.1"', 'host = "elsewhere"', 1))
        return {**SERVICE, "host": here.host, "port": here.port}
    monkeypatch.setattr(run, "wait_for", wait)
    code, got = started(monkeypatch, path, SUPERVISOR_SOCKET="/s")
    assert code == 2 and not got


def test_stopped_while_waiting_is_no_failure(setup):
    p = subprocess.Popen([sys.executable, spec.origin, str(setup({"demo": 1}))], stderr=subprocess.PIPE, text=True,
                         env={**run.os.environ, "SUPERVISOR_SOCKET": "/nowhere/s", "SUPERVISOR_TOKEN": "", "HASSIO_TOKEN": ""})
    assert "Waiting for the broker" in p.stderr.readline()
    p.send_signal(signal.SIGTERM)
    p.communicate(timeout=10)
    assert p.returncode == 0


def test_a_refusal_names_the_device_and_its_files(setup):
    path = setup({"demo": 1})
    (path.parent / "profile.json").write_text((path.parent / "profile.json").read_text() + "\n")
    with pytest.raises(ConfigError, match=r"demo \(profile\.json, site\.json\): fingerprint"):
        run.Bridge(run.load(path))
