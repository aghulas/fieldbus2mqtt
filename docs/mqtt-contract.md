# MQTT contract

Everything is **retained**, sent with QoS 1, UTF-8 JSON except the two availabilities. The bridge takes **no command**.

| Topic | Content |
|---|---|
| `<base>/bridge/state` | `online` while the bridge runs, `offline` otherwise (also its last will) |
| `<base>/bridge/info` | version, run, and for each device: available, profile, errors, points refused, faults of the profile this channel cannot read (`unwatched_faults`) |
| `<base>/bridge/descriptor` | regulation descriptor, format 1 |
| `<base>/<device>/availability` | `online` while the device answers |
| `<base>/<device>/state` | measures and states, by point of the profile |
| `<base>/<device>/settings` | settings, by point |
| `<base>/<device>/faults` | alarms and faults |
| `<base>/<device>/program/<channel>` | weekly schedule; `program/<block>.<channel>` when the profile has several blocks of schedules |
| `<base>/<device>/periods/<block>` | periods of the year (holidays) |
| `<base>/<device>/clock` | clock of the device |

## Is a value good?

A device is there when **both** `bridge/state` and `<device>/availability` say `online`. When the bridge is killed, only the
first one changes: it is the last will.

Every message of a device has:

- `_updated`: when its reading began (UTC). It changes at each reading, also when no value did. The message of a device that
  stopped answering stays, with its old time.
- `_run`: identifies one start of the bridge, the same as `run` in `bridge/info`. Different: the message is from an earlier run.

Within a message:

- `null`: no measurement (a sensor that is not fitted). Some devices give 0 for that, and the profile says so: a true 0.0 is
  then `null` too;
- a key that is not there: not known. The device refused the address (`refused` in `bridge/info`), or gave a content that is no number;
- a code the profile does not list is published as it is, a number.

One failed group does not touch the others: compare `_updated` with the cadence of the descriptor.

## Faults

```json
{"active": [{"code": "AlaData.Example"}], "without_class": [], "acknowledged": [], "blocked": [], "returned": [], "unknown": [],
 "unread": 0, "_updated": "…", "_run": "…"}
```

`active` alone counts as faults. For a controller with a status per alarm:

- `without_class`: listed by the controller as active, but not raised as an alarm (its alarm point is 0). Not a fault.
- `returned`: over, waiting for someone to acknowledge it. `acknowledged`: acknowledged, and **maybe still there**.
- `unread`: alarms that could not be read. When there are some and nothing is known to be active, `active` is **left out**: an
  empty list would say that all is well.

The other lists are only there for such a controller, except `unknown`, which also names a word of faults with bits the
profile does not explain (`{"code": "faults", "bits": 64}`).

## Schedules

```json
{"days": {"1": ["07:30-11:00", "14:00-17:00"], "2": [], "…": []}, "holiday": [], "raw": [730, 1100, 1400, 1700, 0, "…"],
 "_updated": "…", "_run": "…"}
```

`1` is Monday. `holiday` is the day the device follows during its periods, when it has one. `days: null` means that the
schedule could not be read or makes no sense, never that it is empty.

`periods/<block>`: `{"periods": [["05-05", "05-12"]]}`, months and days, every year. `null`: could not be read or makes no sense.

`clock`: `{"device_time": "2026-01-31T08:15", "offset_s": 60}`, local time, good to the minute. Positive when the device is ahead.

### Raw words

These three kinds of messages also have `raw`: the words of the device, unsigned, in the order of its addresses.

```json
{"periods": [["05-05", "05-12"]], "raw": [101, 101, 505, 512, 101, 101], "_updated": "…", "_run": "…"}
```

- The decoded form leaves out the unused slots, and with them the place of the others. For the clock, it leaves out the day
  of the week and the week number, which are not checked. `raw` has everything: use it to compare with
  another reading of the same registers, or to see exactly what changed.
- `program/<channel>`: the words of that channel only, day after day.
- What the words mean depends on the device: see the block of its profile. To know what a schedule does, use the decoded form.
- A change of schedule shows in both forms: something that records changes should leave `raw` aside, or count each one twice.
- `raw: null`: the device did not give all the words. When the words are there and cannot be decoded, `raw` has them and the
  decoded form is `null`.

## Descriptor

No parameter is `open` and none has a `write`. A setting is `closed_here` when the profile carries a right to write it, that
this bridge does not offer; `read_only` when nothing could write it; `unproven` otherwise. The same goes for schedules. Its bounds, when given, are those of the profile. What the format cannot say
is only in the topics: the holiday, the periods, the clock, the alarms without a class, the raw words.
