# Read and control devices

## Thermostat mode and demand

For a live view of **configured mode and actual demand**, select the paths
returned by native discovery. The first command only reads; the second previews
a mode change. One capture reader can watch multiple thermostats.

```bash
tekmar-tn4 watch-climate --device 2 0x12 3 --device 2 0x12 4 --duration 60 --tcp 192.0.2.10:3001
tekmar-tn4 set-climate-mode 2 0x12 3 heat --tcp 192.0.2.10:3001
```

`watch_climate(stream, paths, on_change=callback)` runs until cancellation or
an optional deadline. Pass a `BridgeManagement.native_session()` context's
value to watch without disrupting tHA clients. Active watches request blocks
from the gateway's own source address on the selected trace ports. They
require firmware that orders read completions after earlier trace frames
and loss notices, so an address change or gap retires an obsolete read.
Passive watches never send. A Raw stream remains available for explicit
source addresses or link ACKs. The watcher reads identity and cataloged mode setup once.
There is no periodic poll. An addressed setup update or a change in group,
role, enablement, demand, setback or target queues a targeted read, with at
most one pending follow-up per source and block. A member's heat and cool
hints are compared separately: alternating unchanged reports does not queue
more reads. If initial identification or a mode read went unanswered,
later air traffic can trigger a retry once per distinct operating state,
not once per repeated sample. A source's confirmed mode comes from block `0003`,
never from the update request or an air-group demand flag. A setting change
with no distinguishable bus traffic cannot be detected by this mechanism.
A quiet device can have a confirmed mode but no observed demand. A finite
active watch lists unanswered blocks and exits with status 1 if a selected
path never reported its configured mode.

AirGroupMasterConfig announcements are exposed separately from stored
thermostat configuration. `Tn4Frame.air_group_configuration` and
`state.air_group_configuration(path)` retain the reported current and
previous roles. A different group or master flag prompts an addressed
HeatingSetup read in an active watch. It does not overwrite the configured
mode or group before readback. Identical roles do not start polling, and
an in-flight read from before the change cannot confirm the new setup.

The callback receives a `ClimateChange` with a `Tn4Path` and immutable
current state, or `None` on invalidation. It runs on the event loop and must
not block. Use `source=None` (CLI: `--passive`) to send no requests; omitting
paths in that case watches all observed thermostat identities. Link ACKs
are off unless explicitly enabled with `--ack-port`. Code which
already owns the stream's capture reader can feed its records to
`Tn4State.observe()` directly and inspect `thermostats`, `water_sources`
and `block(path, block_id, selector)`. Supply a new state on reconnect.

`stream.write_thermostat_mode(port, address, ThermostatMode.HEAT, source=...)`
shares the port with the watcher's queued reads. It identifies the device,
checks the requested mode against its model, revision and relevant setup,
reads the current heating setup, and preserves the cycle rate and group ID.
The CLI needs `--confirm` to transmit. A change is confirmed only by a
matching post-write device read, not a link ACK. The native decoder names
Humidity and Backup when devices report them; neither is offered by the
483's remote selector.

For equipment configuration, `NativeClimate.setup` retains `stage_setup`,
`cooling_setup`, `heat_pump_setup`, and `floor_cooling_enabled` from the
reported blocks. `adjustments.fan_setup` includes the coil limits, delay
and purge settings in wire units. An unreported field is unknown, and the
configured stage or floor-cooling flag does not report a live output.
`watch-native` can read the cataloged stage and floor-cooling blocks once
after identification; `--no-thermostat-targets` skips those extra reads.
On the 554, `adjustments.limits` includes the reported minimum room-heat
targets (block `52`). Only slots in the peer's support mask are available;
these values are read-only.

`read-device` also reads cataloged equipment monitors. `NativeClimate.equipment`
keeps the last relay-status readback, filter interval and elapsed time, and
individual runtime registers with their source frames. A stage counter and a
terminal counter are separate, even when both refer to the same equipment.
Do not sum them or infer a current relay state from a counter. The live watch
retains equipment reports it observes but does not poll these registers.
`adjustments.onboard_humidity_enabled` is a separate read of sensor selection,
not proof of a live sample or of enabled humidification or dehumidification.

On the 553, the device scan also reads the verified weather-shutdown,
heat-pump balance point, cooling purge and unoccupied humidity blocks.
Inspect `snapshot.operating_policies` or `state.operating_policy(path)`.
Thresholds use `TargetSlot`, with missing slots left unknown. Apart from
cooling purge minutes, these settings retain raw octets rather than
guessing units or Off values. They do not say whether shutdown is active;
use the separate `state.line_report(path, LineReportKind.WWSD)` for that.
`watch-native` also displays policy reports it sees without polling for them.

## Thermostat sensors

```bash
tekmar-tn4 read-sensors 2 0x12 3 --tcp 192.0.2.10:3001 --json
```

This read-only command identifies the thermostat before querying its room
statistics and individual sensor inputs. Output separates the setup byte,
reported byte, revision-corrected status role and display role. Unknown or
conflicting roles and unusable words are not reported as temperatures.
`unanswered_blocks` lists missing replies, not absent hardware.
`ThermostatSensorMonitor` applies the same source-scoped freshness rules as
`Tn4State`: an unsupported report clears that sample, sensor setup
changes retire affected inputs, and a gateway trace gap invalidates only
the ports it covers. No later sample is accepted on an invalidated path
until its identity is observed again.
`read-device` and active `dump` include the same interpretation without
extra reads.

Use `await read_thermostat_sensors(stream, port, address)` for an addressed
read. Its `device.sensors` contains the room statistics, per-slot readings
and floor mean; `batches` retains the underlying responses. For passive
updates, pass every record from `stream.read()` to a
`ThermostatSensorMonitor`. It starts interpreting inputs after seeing the
source's identity. A capture gap clears its observations; an address move
invalidates the affected paths. Start a new monitor on reconnect.

An active `watch-native` or `NativeMonitor` also reads the identified
thermostat's cataloged room statistics and input blocks. A reported role
change discards the affected input samples and room statistics and queues
fresh reads. Values are the last device samples, not continuous polling;
the separate air-group and slab reports remain the live operating readings.
Use `--no-thermostat-sensors` to skip the extra reads without hiding passive
observations or setup needed by other features.

## Boiler, mixing and tank status

```bash
tekmar-tn4 read-water 0 3 --duration 60 --tcp 192.0.2.10:3001 --json
```

`read-water` stays in Normal mode by default. It asks each
selected port for its master's loop map, identifies an addressable
responder with block zero, and reads the loop setup, equipment banks and
runtime registers cataloged for that plant controller within the same
observation window, including time spent waiting for an occupied port.
A master query does not force a temperature or output report.
The command returns 1 if it heard no operating data; it still prints the
setup and link results. Use `--no-plant-settings` for topology-only queries
or `--passive` to send nothing on tN4. Use `--raw` only to switch the gateway
out of Normal mode. A custom source address or link ACK requires `--raw`.

`read_water(stream, ports, duration=seconds)` accepts a Normal native session
or a Raw stream; a Normal peer capture also works with `source=None`.
It reports gateway trace loss separately from host capture loss. A gateway
gap invalidates observations only on the affected ports; host loss affects
all selected ports. The scan keeps listening after a loss but does not use
the interrupted master claim for further equipment reads. `unfinished_ports`
lists probes still pending when the window ended, not negative replies.
For push updates on one port, feed its records to a `WaterMonitor`; start a
new monitor on reconnect. The native `dump` also includes water sources.

Each source is a physical port, full subnet and node. Prefer an explicit
loop setup over the master's advertised boiler/mix name. A report can be
repeated on another port without that port owning the loop; an unresolved
assignment stays unlabelled. Master and plant-loop status are independent.
DHW status exposes temperatures; the separate tank status retains raw
readings by tank ID because their scale is not established.

For ports that are known to share a tN4 network, pass `--shared-network` to
`read-water` to show one logical system for each shared MasterPresent slot
map. The Python equivalents are `state.water_systems(ports=(0, 2))` and
`result.water_systems(ports=(0, 2))` on a `WaterRead`. Each loop's `source`
is the one path that claims the full subnet with that map and has a known
assignment. Copied status without an announcement is still visible in
`water_sources` but cannot supply that route. Competing claims, duplicate
slots, and setup changes without fresh reports leave the source unresolved.
This is a map of loops, not proof that several routes are one physical
controller. The CLI scopes each port independently unless asked to group.

For example, `state.water_source(path).equipment.outputs` contains the
latest plant reports by output subtype and reported device ID on that path.
A staged boiler reports separate available and operating stage masks; a heat
pump reports counts, and a modulating boiler reports actual modulation.
The advertised count is not a physical inventory. Mixing capability reports
are separate from measurements, and a mixing command is not a measurement.
See the [plant output layouts](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-frames.md#plant-output-subtypes)
for definitions and the fields that remain raw.

`state.plant_registers(path)` and `read_water(...).plant_configurations`
separate the equipment banks, runtime hours and missing block/selector
pairs from operating reports. For example, on a 402, pump-hour selectors
0 and 129 refer to the primary and DHW pumps. A zero availability mask
advertises no instances; a missing mask or a partial hours word is not
zero. An equipment change invalidates readings for the affected instances.
Plant scans also record the supported reset curve, DHW setup and setpoint
setup fields (`02`, `24`, `25`) where the device supplies them. On a 402,
`boiler_energy_hours` is the time-based estimate described in the
[402 monitor menu](https://www.watts.com/dfsmedia/0533dbba17714b1ab581ab07a4cbb521/81499-source/638820695310000000/402-d-07.pdf#page=19),
not a measured energy reading. `energy_savings_hours` is time spent in the
savings state. Missing or partial words are not substituted with zero.

`state.peer_link_counters(path)` and `snapshot.peer_links` expose the peer's
own bus error and event octets (`48`, `49`) and message counts (`62`).
`received_message_count` and `transmitted_message_count` are independent
unsigned 32-bit samples. A missing or incomplete word is `None`, not zero.
The optional transmit count tracks transmissions observed from the peer,
not confirmed delivery. Neither counter is a gateway traffic total.

The reported `port_id` is local to the peer; it isn't the gateway port
in `path`. For automatic scans, the 483 provides a port
selector only for reset controls on nonzero water buses. Other peers need
an observed or explicit selector. No periodic counter reads are added.

## Setpoint controllers

Select the application and the exact stored field to edit a 161 or 162:

```bash
tekmar-tn4 set-setpoint-target 1 0x31 7 dhw wake_occupied 55 --tcp 192.0.2.10:3001
```

The five fields are `wake_occupied`, `unoccupied_sleep`, `away`, `wake`, and
`sleep`. The last two require a separate table with the selected word
supported; they never fall back to the combined fields. The 161 only lets
you adjust the occupied target. See the
[161](https://www.watts.com/dfsmedia/0533dbba17714b1ab581ab07a4cbb521/42727-source/161-dl-06.pdf)
and [162](https://www.watts.com/dfsmedia/0533dbba17714b1ab581ab07a4cbb521/42733-source/638820695640000000/162-d-06.pdf)
manuals for the applications and target ranges.

The command previews by default. With `--confirm`, the client checks the
peer's identity, current application, and supported target fields. It
checks the reported maximum if present, changes one word, and reads it
back. Stored targets use degH even for DHW. For a hot tub target, `off`
uses the word defined by the 483 SW 11 setpoint model; Off encodings for
other applications are not established. This edit does not send a group
enable, change the application, or activate a schedule.

```python
from tekmar_tn4 import SetpointApplication, SetpointSlot, SetpointTargetChange

change = SetpointTargetChange(SetpointApplication.DHW, SetpointSlot.WAKE_OCCUPIED, 55)
preview = await manager.write_setpoint_target(port, address, change)
```

Pass `preview=False` to send and verify. The Raw stream takes the same
change plus an explicit `source=`. Read `control.target(slot)` on a
`NativeSetpointControl` for the stored word and its Celsius value, if
known. `control.writable_target(slot)` also checks model support and usable
values. Its `bounds_celsius` includes a reported maximum if available.
`control.readings` remains separate live status. When compact write readback
omits known sibling fields, the live watch requests the full report once.

## Snowmelt

On an identified snowmelt controller, use `SnowmeltBlock` for addressed
configuration, including melt/storm group IDs, runtimes and slab targets.
A complete target report can construct a native setpoint update:

```python
from tekmar_tn4 import SnowmeltBlock, SnowmeltSetpoint

query = Tn4BlockQuery(peer, SnowmeltBlock.IDLE_SETPOINT)
async with asyncio.timeout(20):
    report = await stream.read_block(port, query, source=source)
slab = SnowmeltSetpoint.from_frame(report)
print(slab.celsius, slab.is_off)
update = slab.update_celsius(2.0, source=source)  # Constructs only.
```

`None` requests Off for Idle or Storm; Melt has no Off setting.
A temperature update does not start a melt cycle. After an intentional
send, read the same block again and check the device's reported value.

**Live status queries.** A device's operating state and slab temperature
are reported as snowmelt status keys, separate from its configuration
blocks. `read_snowmelt_status(stream, port, peer, source=source)` reads
the application and configured zone or sensor number before sending the status request.
It requests the application's cataloged keys by default. The 485's combined
boiler/PWM and boiler/mixing modes use only water detection and slab temperature
by default; recognizing these modes does not enable remote writes.
Pass `keys=bytes([...])`
to select other keys, including melt and storm group IDs. The public
`all_keys=True` option instead sends the 486-style zone wildcard query.
It is available only for a configured zone, not a sensor-only device.
The controller may return many frames with unknown keys, and the batch's
`answered` value means at least one matching frame followed the request;
`complete` remains false because no native total or terminal exists.
An idle window settles a Normal-mode scan, not a proof that all possible
keys were reported.

On a 654, a directed read or scan can time out despite a link ACK.
In Normal mode, subscribe with `manager.watch_status_cache()` before the
read to catch later changes. For a directed read, `complete` means the
requested keys arrived. A [delayed startup burst](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-frames.md#when-to-request-654-status)
can also supply those keys. For independent verification, read after
that burst rather than repeatedly querying during discovery.

Prefer `--keys` when the desired readings are known. Each distinct
snowmelt key takes a slot in the shared MCU status cache. A wildcard
scan can fill the directory. Use the returned reports directly and
check `missed_reports` and `evictions` in `await manager.status_cache.stats()`
before assuming the cache retained them all. Optional scan keys give way
to operating values under pressure and are not automatically re-read.

`NativeStatusQuery.snowmelt(role, number, keys)` takes the **one-based**
configured number, not a native node or the zero-based 17F wire destination.
Both `read-device` and active `dump` use the configuration they already
read from an identified snowmelt controller to request live telemetry.

```bash
tekmar-tn4 read-status snowmelt 2 0x12 3 --keys 19221b --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-status snowmelt 2 0x12 3 --all-keys --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-status clock 2 --peer 0x12 3 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-status master 2 --tcp 192.0.2.10:3001 --json
```

A single 654 can report a zone **and** a sensor. `device.channels` keeps
their words separate, even if both use the same number. `device.primary`
selects the configured zone in a control application, or the configured
sensor in sensor-only mode. It is absent until that endpoint reports.
`channel.operating_state`, `water_detection` and `pump_on` are typed
readings. Use `channel.raw(key)` for any reported word, including unknown
keys. A key has its own gateway receive timestamp; repeated keys use the
latest wire occurrence. The full ordered pairs remain on
`frame.snowmelt_report`. `snapshot.snowmelt_devices`, `read-device` and
`dump` expose the same interpretation. A new occupant, an address change
or a capture gap invalidates the old state.

**Remote Melt and Storm.** The [654 manual](https://www.watts.com/dfsmedia/0533dbba17714b1ab581ab07a4cbb521/81803-source/638820695340000000/654-d-03.pdf)
specifies a setpoint-group enable, not a write to an individual zone's
operating state. Preview the actual group and frame first:

```bash
tekmar-tn4 set-snowmelt-group 0 0x14 6 melt on --tcp 192.0.2.10:3001 --json
```

The command reads the product, application and configured zone. It requests
**both** group assignments from that zone in one status exchange. When the
exchange ends without both keys, it reads both addressed group registers
instead and rejects any disagreement with the partial status. An invalid
complete reply does not fall back to older data or defaults.
To broadcast, explicitly add `--expect-group N --confirm`.
This can affect **every device using that group**, not just the selected
zone. Missing, changed, ambiguous or sensor-only bindings cannot transmit.
`await BridgeManagement(client).set_snowmelt_group(port, address,
SnowmeltOperation.MELT, enabled=True)` uses Normal mode and also defaults
to preview. An intentional send requires `preview=False, expected_group=N`.
Pass `expected_zone` to pin a previously displayed zone as well as the group.
The Raw stream offers the same operation with an explicit source address.

After sending once, the client requests operating state from that zone.
A link ACK, group report, or another sensor's report is not confirmation.
The result distinguishes a reported state, a different operation, an
unanswered read and an unknown send outcome. A local demand can keep a
zone melting after a group is disabled. The CLI exits nonzero if the
observed operation does not match, and never retries the broadcast. During
a watch, a change in the configured group's enable on the observed port
triggers an operating-state read, not an optimistic mode change.
`device.reported_groups` holds a paired observation from the configured
zone. It is separate from `device.setup.groups`, which reflects addressed
registers. The watch asks for the pair once when the zone is established
and the assignments are not already known. It uses the group registers if
the pair is unavailable. After an incomplete exchange with a terminal link
result, fresh valid telemetry from that controller can prompt one more
paired read if assignments are still missing. There is no timer retry.
Neither cached view authorizes a send.

Use `device.setpoint(SnowmeltBlock.MELT_SETPOINT)` for the stored slab target,
not the operating slab setpoint in a status report.
`await manager.write_snowmelt_setpoint(port, address, block, celsius)` reads
the controller's application and previews the edit. Pass `preview=False`
to compare the baseline, write and read the stored block back. Pin the
observed application with `expected_application` when editing from a UI.
Use `None` for Off on Idle or Storm. Zero Celsius is a temperature, not Off;
Melt does not support Off. This operation never issues a group request.
