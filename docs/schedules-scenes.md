# Schedules, line announcements and scenes

## Weekly schedules

Read an addressed device's assignment and the event times it actually
owns. A zone schedule belongs to the device; a system schedule belongs
to its master, not its members. The 033 timer can own up to four
separate system schedules. For example:

```bash
tekmar-tn4 read-schedule 2 0x12 3 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-schedule 2 0x12 3 --channel cool --tcp 192.0.2.10:3001
tekmar-tn4 read-schedule 1 0x14 5 --system 2 --tcp 192.0.2.10:3001
tekmar-tn4 write-schedule 2 0x12 3 occupied monday 07:30 --tcp 192.0.2.10:3001
```

`write-schedule` previews by default. Use the **displayed** event name;
in a two-event schedule Occupied is the Wake wire row, Unoccupied is
the Sleep row. Use a local ten-minute time to add or change an event,
or `disabled` to remove it. A change covers every day in the device's
24-hour, 5-2, 5-1-1 or 7-day grouping. With `--confirm` the client
reads the owner, updates only the selected fields and verifies by a
fresh addressed read. It does not activate a schedule or change a
thermostat's mode as a side effect.

```python
from calendar import Day
from datetime import time

from tekmar_tn4 import ScheduleChange, ScheduleEvent, ScheduleTarget, read_weekly_schedule

target = ScheduleTarget(peer)
week = await read_weekly_schedule(stream, port, target, source=source)
for row in week.rows:
    print(row.display_event.name, row.days)  # Monday first; None means unknown.
change = ScheduleChange(ScheduleEvent.OCCUPIED, Day.MONDAY, time(7, 30))
preview = await stream.write_schedule_time(port, target, change, source=source, preview=True)
```

Calendar rows retain raw ten-minute slots (144 = disabled), including unknown
codes. `row.time_on(Day.MONDAY)` returns a time only for a known enabled slot.
Missing times and conflicting timer headers mark a table incomplete. `dump` and
`read-device` also assemble calendars from the block replies they already
received. Given a native snapshot, `snapshot.schedule_directory.system(2,
ports=(0, 1))` returns observed masters and members within those lines;
`owner` is absent if there is no master or more than one distinct master.
The library never forwards a member edit to a guessed owner.

`state.schedule(path).local_override` exposes a supported block `0037`
report separately from the assignment and current event. `read-device`
and `dump` include it on cataloged models that answer, and passive watches
retain it when observed. A zero support mask supplies no state; a supported
zero means Wake. Unknown mode codes stay raw. No override write is offered.

For low-level work `WeeklyEvent.from_frame(report, profile=week.config.profile)`
parses a complete row and preserves its indexed header. Early 552/557
revisions use a different weekday order, so a single-schedule row requires
identification before it can be interpreted as calendar days. Plain
`frame.decoded` shows the nominal wire slots, not a revision-corrected calendar.
Named weekday edits through `write-block` also identify their target first.
Use setup block `0x0f` to assign a capable device its own zone schedule
(`heating_schedule_id=1`) or a shared role. These changes are separate from
editing event times; the client refuses setup rewrites that could silently
demote a master. See the [native schedule reference](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-frames.md#weekly-schedules).

Use `configure-schedule` to change an assignment or format, optionally with
one or more event times in the resulting format. For example, preview
starting a local two-event schedule on an identified device:

```bash
tekmar-tn4 configure-schedule 2 0x12 3 --binding zone --cycle seven_day \
  --events 2 --time occupied monday 07:30 --time unoccupied monday 22:00 \
  --tcp 192.0.2.10:3001 --json
```

Apply that preview only after checking the scope and existing times. Add
`--expect-binding none --confirm` if the device is currently off. Other
assignments include `member_2` and `master_2`. Changing an assignment does
not select an owner automatically or alter another device's assignment.
`--channel` selects which assignment byte to edit on devices with separate
heat and cool assignments; it does not select a different stored calendar.

The operation requires fresh, supported rows before activating a schedule.
It preserves times you did not specify and refuses to merge conflicting
days without an explicit replacement. The format edit is last for a local
table. For an already-owned 033 slot, use `--system 1` through `--system 4`
to edit the format on all four indexed rows, preserving the selector and
master bit. Remote enabling or disabling of timer slots is not established.

In Python use `await manager.configure_schedule(port, target,
ScheduleSetupChange(binding=ScheduleBinding.ZONE, times=(change,)))`.
Preview is the default. Pass `preview=False` and `expected_binding` to
apply; Raw additionally takes `source=`. An interactive client can pass
`expected_config=week.config` instead to reject a changed assignment, format
or indexed timer setup before planning an edit. The client rechecks its baseline,
and Normal firmware also guards each write. A fresh matching readback, not
a link ACK, verifies a step. tN4 has no atomic multi-block update. A failure
stops the plan and returns the completed or attempted steps and remaining
unsent blocks. The client does not roll back or replay an edit.

## Line announcements

`watch-native --passive` emits a `line_report` when an observed clock, scene,
setpoint group, outdoor temperature, warm-weather shutdown, network lock,
gateway-access status or zone-sync announcement changes. `dump` includes the
latest `line_reports` per capture window. Each includes the port, source
address, gateway capture time and exact native body. No query is needed.

Use `state.line_reports_for(path)` to enumerate a sender's observations, or
`state.line_report(path, LineReportKind.SETPOINT_GROUP, group=4)` to select
one. Requested and actual group enables are separate. A source can be a line
master or the gateway itself: a scene announcement is not proof that every
device changed setback. Repeats refresh the timestamp; use the frame stream
to see each repetition. An observed capture gap, source replacement or address
change discards the affected state rather than reporting a fabricated value.

**Network faults.** `watch-native --passive` reports native `3D7` alarms and
explicit clears without sending a query. `dump` includes the last report
per source for each continuous capture window. In Python,
`state.fault_report(path)` is `None` until that source has reported. Otherwise
`report.fault` exposes the exact word, code, six-bit instance, two-bit
priority and, where documented, circuit state or descriptor detail. A clear
has `report.fault.is_clear` set; it does not clear another source. Equal
reports refresh the receive timestamp without generating a change. A gap
or address reassignment makes the affected observation unknown, not clear.

Normal-mode `NetworkError` carries the same two bytes but no source.
`decode_network_error(word).fault` exposes their native interpretation;
the last Normal-mode word is not a list of all faults on the installation.

These commands preview the exact native frame offline. Sending requires
`--confirm`, a transport and an explicit list of physical ports:

```bash
tekmar-tn4 network-init --ports 2 --json
tekmar-tn4 set-clock 2030-07-15T00:30 --dst --ports 0 2 --json
tekmar-tn4 set-group 4 on --ports 1 --json
tekmar-tn4 set-zone-sync --cycle 0 --purge on --target outdoor-reset --ports 2 --json
```

`LineBroadcast.clock(...)`, `.group(...)`, `.zone_sync(...)` and `.scene(...)`
provide the equivalent Python API. Inspect `announcement.message.to_bytes()`
or call `await announcement.send(BridgeManagement(client))` on an open Normal
session. These commands default to Normal and do not interrupt inventory,
tracing or stock clients. Use `--raw` (or pass an open Raw stream) when a
custom source address is needed. No command silently falls back to Raw mode.
Each selected port has its own outcome. A gateway expiry means it never
started; a host timeout leaves the outcome unknown. Neither causes a retry.
A link ACK does not mean every controller applied the announcement.

`LineBroadcast.network_init((2,))` builds the stock 482's empty class-1
`3DF` probe. Raw mode sends it only on request. There is no defined
application reply: a link ACK does not identify a master or a thermostat.
Use `read-status master` to request MasterPresent instead. Do not repeat
`3DF` as a status poll: it may delay a 654's
[zone announcements](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-frames.md#discovery-and-delayed-status).

To look up a 161/162's remote-enable assignment, use
`set-device-group PORT SUBNET NODE on --tcp HOST:PORT`. The default only
reads the identity and setup. To transmit, add **both** `--expect-group N`
and `--confirm`: if the freshly read group differs, no enable is sent.
The command broadcasts to the group, not solely to the selected device.
A DHW, pool or unassigned application has no remote-enable group. In
Python use `await DeviceGroupBinding.read(BridgeManagement(client), port, address)` and
`binding.announcement(expected_group, enabled=True)`. Incoming
`frame.group_report` exposes the source's requested and actual bits
separately. An echoed command is not a group report.

## Scenes

Scenes are system-wide announcements, not a thermostat mode or schedule
edit. Use the numbers **1 through 8** printed on user switches. Preview the
exact frame and the physical lines it would reach without opening a connection:

```bash
tekmar-tn4 select-scene 6 --ports 0 2 --json
```

To transmit, add an endpoint and `--confirm`. There is one attempt per
selected port; the CLI reports each link's outcome and exits nonzero if any
port was not link-acknowledged. An ACK does **not** mean every device on a
line acted. The Python equivalent in an active Normal session is:

```python
from tekmar_tn4 import BridgeManagement, Tn4Address, NativeScene, SceneSelection

selection = SceneSelection(NativeScene.TEMPORARY_OCCUPIED, (0, 2), Tn4Address(0, 0))
results = await selection.send(BridgeManagement(client))
```

`monitor` decodes announcements. In Python, `Tn4Frame.scene_report`
provides the received ID, duration and any extension; the frame identifies
the line and sender. Captures can include the host's own transmission.
There is no known current-scene request: do not infer the active scene on
startup or from a device's configured response.

To inspect one device's participation and response settings, read block
`0x0e` or use `await SceneSetup.read(stream, port, peer, source=source)`.
Only supported slots are reported. To preview a change to one such slot:

```bash
tekmar-tn4 scene-response 2 0x12 3 4 schedule --tcp 192.0.2.10:3001 --json
```

Adding `--confirm` edits the device and reads the field back. It does not
activate the scene. See the [wire IDs, durations and response table](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-frames.md#system-scenes).
