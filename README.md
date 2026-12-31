# fieldbus2mqtt

Publishes on MQTT what building equipment (ventilation units, extractors, controllers) measures and how it is set. The
equipment is described by a **profile**, not by code: the bridge itself knows no brand and no model.

> **Alpha, and read-only.** Tried on simulated equipment only. It has no command topic, and its Modbus client holds no
> function that writes.

It takes the profile and the site declaration of [`fieldbus-guard`](https://github.com/aghulas/fieldbus-guard), reads
over Modbus TCP, and publishes values, faults, weekly schedules, holidays, the clock of the device, and a
[regulation descriptor](https://github.com/aghulas/weishaupt2mqtt/blob/main/docs/regulation-descriptor.md) that says what
all of it means. It needs neither Home Assistant nor any assistant.

No real equipment profile comes with it: the example is an invented extractor.

## Use

```bash
pip install -e .
fieldbus2mqtt examples/config.toml --check        # is the configuration valid? contacts nothing
fieldbus2mqtt examples/config.toml --descriptor   # what would be described; contacts nothing
fieldbus2mqtt my-config.toml --once               # read each device once and print, without a broker
fieldbus2mqtt my-config.toml                      # run
```

The password of the broker is read from `FIELDBUS2MQTT_PASSWORD`, and refused in the file. `FIELDBUS2MQTT_USERNAME`, when set,
wins over `mqtt.username`.

| Option | Default | |
|---|---|---|
| `mqtt.host`, `port`, `username` | –, 1883, – | |
| `mqtt.client_id` | `fieldbus2mqtt-<base_topic>` | must be the only one of that name on the broker |
| `bridge.site` | – | site declaration |
| `bridge.base_topic` | `fieldbus` | |
| `bridge.timeout_s`, `pause_ms` | 5, 50 | longest wait for one answer; pause between two requests |
| `bridge.offline_after` | 3 | rounds without an answer before a device is said offline |
| `devices.<name>.profile` | – | its fingerprint must be the one of the site declaration |
| `devices.<name>.label` | the one of the site | |
| `devices.<name>.state`, `settings` | – | points to read on top of the views of the profile |
| `devices.<name>.units` | – | unit chosen on the device, when the profile only names a kind: `{T = "°C"}` |
| `devices.<name>.cadence_s` | 60, 60, 300, 900 | `state`, `faults`, `settings`, `schedules`; 10 at least |

The account on the broker needs to write below `base_topic`, and to read `<base>/bridge/info`: without that, what a removed
device left there is not cleared. The broker must accept a message as large as the descriptor (over 100 KB for a large profile).

## In a container

`docker build -t fieldbus2mqtt .` makes an image with the bridge alone. It reads `/config/fieldbus2mqtt.toml`, with the profile
and the site declaration next to it:

```bash
docker run --rm -v "$PWD/my-site:/config:ro" -e FIELDBUS2MQTT_USERNAME -e FIELDBUS2MQTT_PASSWORD fieldbus2mqtt
```

As a Home Assistant add-on (`services: mqtt:need`), it asks the Supervisor for the account of the broker and waits until there is
one. `mqtt.host` and `mqtt.port` must be those the Supervisor gives (`core-mosquitto`, 1883): the account goes nowhere else. The
account is read once, at the start: restart the add-on if it changes.

The topics are in [docs/mqtt-contract.md](docs/mqtt-contract.md).

## How it reads

- One connection per device, one request at a time, closed after each pass: some controllers accept very few clients.
- Only addresses the profile describes, never across a hole, and no more registers at once than the profile says.
- An address the device refuses is found by asking in smaller pieces, then left alone for 15 minutes.
- A device that does not answer is not asked for its other groups in the same round, and never stops the other devices.
- A value is published with the time it was read. Nothing is published from a pass that failed.

## Limits

- Modbus TCP only: no serial line, no BACnet, no EXOline yet. `ModbusTcpReader` is a `fieldbus-guard` backend, and
  another one can take its place.
- Exception 4 (device failure) is taken for "not now", so a device that answers it for a missing address loses the whole group.
- The bridge cannot check the software version of the device over Modbus: it trusts the profile and says so (`checked: false`).
- No Home Assistant discovery.

## Tests

`pytest` starts a Modbus simulator (`pymodbus`) and, when `mosquitto` is installed, a broker of its own on a free port.
MIT license.
