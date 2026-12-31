"""A Modbus TCP device made of a dictionary, which refuses the addresses it does not have, and can misbehave."""
from __future__ import annotations

import asyncio
import json
import shutil
import socket
import struct
import subprocess
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
TABLES = {1: "coil", 2: "discrete", 3: "holding", 4: "input"}


class Device:
    def __init__(self) -> None:
        self.words: dict[str, dict[int, int]] = {t: {} for t in TABLES.values()}
        self.requests: list[tuple[int, int, int]] = []      # (function, start, count)
        self.connections = self.open = self.most_open = 0
        self.silent: set[int] = set()                       # start addresses it never answers
        self.mute = False                                   # accepts, never answers
        self.delay = 0.0
        self.exception: int | None = None                   # answers this to everything
        self.mangle = None                                  # frame -> frame
        self.server: asyncio.Server | None = None
        self.port = 0
        self._writers: set[asyncio.StreamWriter] = set()

    def put(self, table: str, start: int, *values: int) -> None:
        self.words[table].update(enumerate(values, start))

    async def start(self) -> None:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self.server:
            self.server.close()
            for w in list(self._writers):
                w.close()
            self.server = None

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        self.open += 1
        self.most_open = max(self.most_open, self.open)
        self._writers.add(writer)
        try:
            while True:
                head = await reader.readexactly(7)
                transaction, _, length, unit = struct.unpack(">HHHB", head)
                body = await reader.readexactly(length - 1)
                function, start, count = struct.unpack(">BHH", body[:5])
                self.requests.append((function, start, count))
                if self.mute or start in self.silent:
                    continue
                await asyncio.sleep(self.delay)
                have = self.words.get(TABLES.get(function, ""), {})
                values = [have.get(a) for a in range(start, start + count)]
                if self.exception or function not in TABLES or None in values:
                    answer = bytes([function | 0x80, self.exception or 2])
                elif function in (1, 2):
                    packed = bytearray((count + 7) // 8)
                    for i, v in enumerate(values):
                        packed[i // 8] |= bool(v) << i % 8
                    answer = bytes([function, len(packed)]) + packed
                else:
                    answer = bytes([function, 2 * count]) + struct.pack(f">{count}H", *values)
                frame = struct.pack(">HHHB", transaction, 0, len(answer) + 1, unit) + answer
                writer.write(self.mangle(frame) if self.mangle else frame)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self.open -= 1
            self._writers.discard(writer)
            writer.close()


def demo(device: Device) -> None:
    device.put("input", 0, 185)
    device.put("input", 5, 0)
    device.put("holding", 10, 200)
    device.put("holding", 12, *struct.unpack(">HH", struct.pack(">f", 1500)), *struct.unpack(">HH", struct.pack(">f", 1450)))
    device.put("holding", 20, 2, 2, 180)
    device.put("holding", 100, *[0] * 32)
    device.put("holding", 100, 815, 1200, 1300, 1630)
    device.put("coil", 0, 0, 0)


@pytest.fixture
async def device():
    d = Device()
    demo(d)
    await d.start()
    yield d
    await d.stop()


@pytest.fixture
def setup(tmp_path):
    """Writes a configuration for {name: port} and returns its path."""
    def make(ports: dict[str, int], *, broker: int = 1, bridge: str = "", device: str = "", profile=None) -> Path:
        site = json.loads((ROOT / "examples/demo-site.json").read_text())
        demo_site = site["equipment"].pop("demo")
        raw = (ROOT / "examples/demo-extractor.json").read_bytes()
        if profile is not None:
            import hashlib
            raw = json.dumps(profile).encode()
            demo_site["profile"]["sha256"] = hashlib.sha256(raw).hexdigest()
        (tmp_path / "profile.json").write_bytes(raw)
        text = [f'[mqtt]\nhost = "127.0.0.1"\nport = {broker}\n[bridge]\nsite = "site.json"\ntimeout_s = 0.3\npause_ms = 0\n{bridge}']
        for unit, (name, port) in enumerate(ports.items(), 1):
            site["equipment"][name] = {**demo_site, "identity": f"DEMO-{name}",
                                       "channels": {"modbus": {"host": "127.0.0.1", "port": port, "unit": unit}}}
            text.append(f'[devices.{name}]\nprofile = "profile.json"\n{device}')
        (tmp_path / "site.json").write_text(json.dumps(site))
        (tmp_path / "config.toml").write_text("\n".join(text))
        return tmp_path / "config.toml"
    return make


@pytest.fixture
def profile():
    return json.loads((ROOT / "examples/demo-extractor.json").read_text())


class Broker:
    def __init__(self, folder: Path) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.log = folder / "mosquitto.log"
        self.process: subprocess.Popen | None = None

    def start(self) -> None:
        # No configuration file: on Ubuntu, AppArmor keeps mosquitto from reading one here. It then listens on this
        # machine only, without a password, and keeps nothing on disk.
        with self.log.open("a") as log:
            self.process = subprocess.Popen(["mosquitto", "-p", str(self.port)], stdout=log, stderr=log)
        for _ in range(100):
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    return
            time.sleep(0.05)
        raise RuntimeError(f"mosquitto does not start: {self.log.read_text()[-500:]}")

    def stop(self) -> None:
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process = None


@pytest.fixture
def broker(tmp_path):
    if not shutil.which("mosquitto"):
        pytest.skip("mosquitto is not installed")
    b = Broker(tmp_path)
    b.start()
    yield b
    b.stop()
