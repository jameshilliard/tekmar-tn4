# Use the native bridge

## First connection

```python
from tekmar_tn4 import BridgeClient, GatewayEndpoint, Tn4Frame, open_gateway

async def read_frame() -> None:
    endpoint = GatewayEndpoint.tcp("192.0.2.10", 3001)
    async with open_gateway(endpoint) as bridge:
        assert isinstance(bridge, BridgeClient)
        print(await bridge.panel())
        async with bridge.stream() as stream:
            while True:
                frame = await stream.read()
                if isinstance(frame, Tn4Frame):
                    print(frame.port, frame.message_id, frame.decoded)
                    break
        print(stream.diagnostics)
```

`monitor` streams native peer frames in Normal mode without resetting
inventory or interrupting stock tRPC reporting. `discover` sends one read-only block-zero
request per observed port/subnet to identify all answering nodes, including
quiet thermostats and plant masters. `dump` then reads the cataloged and
previously observed blocks for those receive paths and prints the panel
state, native frames and receiver summaries. See the firmware's
[frame catalog](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-frames.md)
and [binary UART protocol](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tpck-bridge.md).

`SnowmeltMessage` and `ModeSyncMessage` are native header ID enums.
`TN4_MESSAGE_NAMES` includes name-only entries; their payload is retained
as `opaque_hex`, not guessed.

`Tn4Message.destination_nodes` lists explicit native destinations for
block operations and the seven stage demand, purge and override commands.
An empty tuple means the bitmap selected no nodes; `None` means the message
doesn't establish a native destination. Group IDs, I/O payload endpoints
and RH selectors are not assumed to be native node addresses.
For a stage command, `message.stage_selection` exposes its subnet, selected
nodes, stage bit and raw output level. See [stage commands](#stage-commands)
for sending them without leaving Normal mode. Neither an observed command
nor a link ACK is a report of the actual output state.

## Discover devices

Discovery reports receive paths, **not a count of physical devices**:
a plant controller can forward the same identity onto multiple lines.
An unknown model or a missing reply never promotes a link ACK to an
identity. The node lock bit does not create a second device on a path.
Each result distinguishes the catalog's candidate blocks from those
actually reported with supported bytes during the scan.

Early 541, 542, 161 and 162 devices can report byte-swapped J numbers.
The native decoder recognizes the documented product/J pairs; the 537
also has a known zero-product/J1161 pair. Raw identification fields
remain available in captures. A supported J of zero is a corrupt
identification, not a missing field or evidence of a replacement.
Block `00` also carries the Z revision and maximum tN4 protocol version.
`DeviceIdentity.software_version` combines J and Z as a label such as
`J1234C` when both are known; `DiscoveredDevice.software_version` does
the same for the stock DeviceVersion word. The tN4 version is separate.
Normal inventory can also label identified reset controls, mixing
modules, timers, zone modules, power managers and switches. Recognizing
the model does not create tHA temperature, mode or fan controls.

```bash
tekmar-tn4 discover --tcp 192.0.2.10:3001 --duration 45 --json
```

Use `--probe-subnet PORT:SUBNET` to include a known silent subnet, or
`--passive` to skip all native requests. Discovery and dump stay in Normal
mode by default, including while probing. The gateway attempts one read of
identity block 00 per observed or specified subnet. A MasterPresent header
supplies that subnet even at node zero; its advertised loop slots are not
probed as local subnets. The node-zero marker gives no device identity,
and neither does a link ACK. The listening window stops new probes;
already submitted Normal probes finish before a subsequent scan reuses the
ports. Active and passive thermostat and device watches also stay in Normal
mode. Use `--raw` to
explicitly select Raw capture. A solitary peer in Raw can need a link
ACK to deliver its frames: `--ack-port PORT` is explicit and repeatable.
By default the gateway does not ACK incoming Raw frames. Use a longer
window if devices have not yet answered. Scanning does not change setpoints.

```python
from tekmar_tn4 import BridgeManagement, discover_native

async with bridge.normal(select_mode=False) as client:
    async with BridgeManagement(client).native_session() as native:
        result = await discover_native(native, duration=45)
for device in result.devices:
    print(device.port, device.address, device.identity)
```

The scanner owns the capture consumer for the window; `on_record` can
observe the same traffic. For an ongoing subscription, feed records (including gaps) from
your own receive loop to `NativeInventory.observe()` instead.

For a long-running read-only consumer, use
`async with BridgeManagement(client).peer_capture(ports) as peers` on an
open Normal session. `await peers.read()` returns peer frames, invalid
receptions, or an ordered loss notice. Gateway transmissions, early-start
frames and tRPC packets are not peer updates. A `GatewayTraceGap` gives
the affected ports and the total number of lost gateway records; an ordinary
`CaptureGap` indicates host backlog. Feed gaps to `Tn4State.observe()`
as well as frames: an address or a group master could have changed.
Direct serial captures restore the trace mask on exit, including cancellation.
[Shared TCP captures](monitoring.md#clients-sharing-the-gateway) add ports
without removing other listeners' subscriptions. Older firmware
without ordered loss notices is rejected, not silently switched into Raw.

For a model-aware read of one device, use its physical port, native subnet
and node from discovery, for example:

```bash
tekmar-tn4 read-device 2 0x12 3 --tcp 192.0.2.10:3001 --json
```

`read-device`, `read-sensors` and `read-schedule` default to Normal mode;
use `--raw` explicitly to select Raw. Pass either an open
`BridgeManagement(client)` or a Raw stream to the read helpers.
`read_native_snapshot(stream, devices)` implements the device scan and the
device-read phase of `dump`. Its block reader, `read_native_devices()`,
confirms identity before expanding a model's block list.
Unknown models can still be queried for blocks and
selectors previously observed on that path. An explicit zero availability
mask advertises no instances; a missing mask does not. Read batches group
nodes sharing a subnet, block and selector into one request. Results contain
the link outcome, matching frames (including raw bytes and field support
masks), and any nodes that didn't reply. A missing reply means unknown.
Use `--block-timeout` on `dump` or `--timeout` on `read-device` to
adjust the deadline (default 20 seconds for dump, 25 for device reads). Missing peers get
one read-only retry by default; `--block-attempts 1` disables it. Peers
that already replied are not queried again in the retry. A missing Raw TX
result stops that port; its send slot may still be occupied. An explicit
Normal gateway expiry frees the slot even if it never transmitted. `--duration` on
`dump` bounds discovery only. No settings or counters are written.

## Normal and Raw sessions

Use `bridge.normal()` to run tRPC on the **same** custom-firmware connection:

```python
async with bridge.normal() as client:
    addresses = await client.get_inventory_addresses()
```

Normal and Raw sessions take exclusive turns on the link. The Normal client
is valid only inside its context. A cold gateway needs time to hear devices;
its inventory is not the same as the list of all native frame sources. See
[Normal method coverage](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/normal-mode.md)
before using other vendor client methods on custom firmware.

On a 485, `await BridgeManagement(client).read_alert_inputs()` reads all
three local alert inputs in Normal mode. Each `AlertInputReading` contains
the zero-based channel and the effective alert after its Make/Break switch
(`True`, `False` or `None` for unknown). The gateway reports changes and
refreshes all three about once a minute, independently of tN4 traffic.
Use `AlertInputReading.from_message(packet)` for those reports. The 482
has no such inputs; Raw mode does not stream these reports.

Use `bridge.stream()` for extended Raw: it provides the low-level `RawLink`
interface and typed device operations. Use `bridge.base_stream()` only when
you need the 485 base format. Its `read()` returns native captures without
RX flags; `submit(port, body)` and the atomic five-port `submit_all(body)`
return after writing to the UART. The base profile has no transmit result.
It cannot confirm that the gateway admitted a submission, let alone that a
peer acted on it. Neither Raw profile changes a device setting on entry.

Cancelling a Raw session during a mode change waits for the bounded
handshake and restores Normal while the link is healthy. If the connection
is lost before acknowledgement, reconnect and explicitly select Normal;
closing a serial port does not reset the gateway.

Custom Normal mode implements all 26 input method IDs in stock J1196J
and acknowledges valid incoming tN4 frames, including on a single-peer
line. It sends a startup probe on quiet ports and queries for a master
on link-up. It does not continuously scan. Raw sessions initiate neither
probe, and Raw receive ACK remains opt-in. Normal mode yields to a winning
sender and can reattempt a pending operation; neither mode replays a write
just because its ACK was missing. Normal mode drives a six-bit error flag
on a bad frame or a missing ACK for its own send. Raw mode never emits that
flag, even on ports selected for receive ACKs. For fault handling and
remaining differences from stock, see the
[bus compatibility notes](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/normal-mode.md#bus-compatibility).

The CLI `request` command uses Normal mode on custom firmware by default.
For example, with a previously discovered tHA address:

```bash
tekmar-tn4 request CurrentTemperature address=1001 --tcp 192.0.2.10:3001 --json
```

Use `client.reports()` inside `bridge.normal()` for unsolicited temperature
and demand updates; enable them with `await client.set_reporting_state(enabled=True)`.

## Trace a physical thermostat change

On custom firmware, trace both
directions of one tN4 port while the ordinary gateway keeps running:

```bash
tekmar-tn4 trace-normal --port 1 --duration 60 --tcp 192.0.2.10:3001 --json
tekmar-tn4 request HeatSetpoint address=1001 setback=7 --trace-port 1 --tcp 192.0.2.10:3001 --json
```

Check the air-group status (`0x36F` member or `0x377` master) for the new
**active target**, then look for a tRPC HeatSetpoint or CoolSetpoint report.
This distinguishes a change not yet seen on the bus from one already received
by the gateway. A different schedule period's stored setting need not appear
in the live target. Check the final drop counts before interpreting silence.
Repeat `--port` to select several lines; omitting it traces all five. Native
records carry gateway uptime; every packet row has a host monotonic observation
time. Normal replies can overtake buffered diagnostics on a busy UART.

For an existing Normal client, subscribe alongside requests and reports:

```python
async with BridgeManagement(client).trace([1]) as trace:
    async for event in trace:
        print(event)
```

The bounded observer doesn't steal responses. It exposes
native RX, the origin and outcome of gateway TX attempts, invalid captures
and both directions of tRPC. Exiting restores the previous trace mask on
direct serial only.
Tracing never enables reporting, changes mode, or grants raw transmit access.
Use `trace-normal --status` to inspect the gateway's mask and lifetime
drop counts, or `trace-normal --stop` to clear a trace after a disconnect.

For instrumentation, wrap custom connection creation in
`tekmar_tn4.wire_trace.observe_bridge_packets(callback)`. For each received
or submitted application packet, the synchronous callback gets
`(packet, outbound, literal_header)`. The second argument is true for host
TX, and the third is true when the length and type bytes are literal.
Observation does not enable tracing or capture ROM ISP bytes.
`tekmar_tn4.raw.decode_raw_packet(packet)` decodes a gateway-to-host Raw
record without taking ownership of the stream.

If the gateway advertises `BridgeFeature.NORMAL_IDENTITY`, use
`await BridgeManagement(client).request_identity(native_path)` while
tracing that port in Normal mode. It queues only an addressed read of
native identification block 00. Match the actual port, subnet and node of
the resulting report. A successful request or link ACK does not confirm
a model, and a node without a response remains unidentified.

Base Raw uses the 485 serial format: TPCK length and type bytes are
literal, and type `0x01` service `0x00` carries a port, four timestamp
bytes, and the native body. A host send puts zero in the timestamp field.
`BridgeClient.stream()` opts into extended transmit results and diagnostic
records. Its RX and invalid-frame payloads match Normal trace, including
the RX flags after the native body (`Tn4Frame.rx_flags`). Extended Raw
marks the gateway's own transmissions with `RxFlag.LOCAL_ECHO`. They remain
visible in captures but never count as peer identity, state or readback.
Base Raw has no origin bit; Normal trace already omits local echoes. Normal keeps
stock TPCK framing and uses type `0xD0` for its gateway-to-host traces.

**Gateway traffic counters.** With `BridgeFeature.TRAFFIC_COUNTS`, use
`BridgeManagement(client).traffic` in Normal mode or `stream.traffic` in
Raw mode. Await `traffic.port(port)` or `traffic.device(Tn4Path(...))`,
or enumerate `async for device in traffic.devices()`. These read the gateway's
saturating 32-bit counters, including time without a host. Port totals run
from boot; physical route totals run while the route is retained. A value
of 4,294,967,295 is a lower bound. Enumeration retries if membership
changes. RX
excludes local echoes; invalid RX and unaddressed TX remain port totals.
TX ACK measures a link outcome, not application acceptance.

**Gateway error diagnostics.** The custom firmware counts errors even when no
host is listening. `errors` subscribes to changed counters without changing
the current Normal/Raw mode, trace, thermostat reporting or link ACKs.

```console
tekmar-tn4 errors --source 1 --source gateway --duration 60 --tcp 192.0.2.10:3001 --json
tekmar-tn4 errors --source 1 --read crc --tcp 192.0.2.10:3001
```

Each report identifies the port or gateway, reason, last-seen gateway uptime
in milliseconds and lifetime count. Repeats can share one notification.
Counts saturate at 32 bits and reset at boot. This is not a frame capture or
a device's network alarm word. Use `errors --status` to see enabled sources
or `errors --stop` to disable all sources for every listener. A clean watch
exit restores the previous selection on direct serial only.
[Wire format and reason codes](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tpck-bridge.md#error-reporting).

```python
from tekmar_tn4 import ErrorReason, ErrorReporting, ErrorSource

# On an open tRPC client; use stream.error_reporting inside bridge.stream().
errors = ErrorReporting(client)
crc = await errors.counter(ErrorSource.PORT_1, ErrorReason.CRC)
async with errors.watch([ErrorSource.PORT_1, ErrorSource.GATEWAY]) as reports:
    async for counter in reports:
        print(counter.source.name, counter.reason.name, counter.count)
```

Custom bridge wire version 8 uses saturating 32-bit counters for capture
and trace drops, edge counts and panel events. They reset at gateway boot,
not on a mode change. Application sessions reject older custom wire
versions; only stock commands retain backward compatibility. Per-frame
uptime and hardware timer readings are still 32-bit timestamps.

Custom Normal mode obtains missing fields from the device on its own port.
A tHA ModeSetting Request returns the thermostat's recent confirmed mode,
even when another command is using its port. With a missing or invalidated
sample, overlapping readers share a native heating-setup read. A change in
heat/cool enablement, demand, setback or active target can trigger that read;
none of these is itself a configured mode. Reporting publishes confirmed modes
on enable and on change. A controller using `bridge.normal()` consumes these
reports directly; the stock client retains targeted reads after related
reports because stock firmware doesn't reliably push configured mode. The gateway
does not poll the inventory on a quiet bus or pause all ports after
`WaterCycleStart`. In Raw mode the frame is available as native plant
telemetry. A passive Python watch (`source=None`) sends nothing.

In custom Normal mode the mode, heat/cool/slab setpoint, fan and humidity
limit setters wait for device readback. Inspect the returned `mode`,
`setpoint` or `percent`: the device can
keep its previous value or return `0xff` (unavailable). A timeout does not
prove the write failed; read before retrying. For a quiet device use
`timeout=12` to allow the gateway's ten-second transaction to finish.
Stock firmware uses its original write-echo matching.

For an addressed setpoint controller, use `set_setpoint_device_celsius()`
or `set_latest_setpoint_device()` (raw degH). Custom Normal mode returns
the verified 16-bit target in `temp` and the resolved `setback`. These
are not thermostat HeatSetpoint bytes or snowmelt group enable commands.

`await client.get_outdoor_temperature_celsius()` returns the selected
network temperature, or `None` if there is no source. An unanswered read
raises `TimeoutError`. To provide a fallback source, call
`await client.set_outdoor_temperature_celsius(value)` with a fresh sample
before four minutes elapse. A network sensor takes priority: the Update
reply's `temp` is the selected value in degH, not necessarily the supplied
value. An unsent update superseded by a newer sample returns `None`.
The client does not refresh an old sample on its own.

`set_humidity_min()` controls humidification and `set_humidity_max()`
controls dehumidification; measuring RH does not imply either is enabled.
The low-level fan client uses the device's wire units. On a discovered
device the high-level fan setter and decoded runtime use physical percent,
including the 10-percent steps on the 544, 545 and 546.

## Addressed native reads

For an addressed native read, use the physical port and wire address
from a frame observed on that line. These are not tRPC decimal addresses:

```python
import asyncio

from tekmar_tn4 import Tn4Address, Tn4BlockQuery

source = Tn4Address(0, 0)  # Host-supplied gateway address.
query = Tn4BlockQuery(frame.message.source, 0x10)
async with asyncio.timeout(20):
    report = await stream.read_block(frame.port, query, source=source)
print(report.decoded)
```

`read_block()` waits for a new report from that port, subnet and node for
the requested block. Indexed blocks require a selector, including zero;
for example, `Tn4BlockQuery(peer, SnowmeltBlock.SLAB_HIGH, selector=0)`.
No records are taken from the normal capture stream. One block read can
be pending per port. Choose an application deadline: some physical
controllers take over ten seconds to report. There is no request ID, so
a matching report is a device observation, not proof that a particular
request caused it. A zero support mask conveys no value. An indexed
report without a supported selector remains in the capture stream, but
cannot complete a read for a particular selector.

Keep the full source node from a report for diagnostics. For an addressed
write, the 483's block writer and the original 482 address the five-bit
node, not its lock flag. `Tn4Message.update_block()` makes this conversion
and rejects node zero; it does not change the caller's source address.

The shared decoder covers all 166 addressed block layouts registered in
the 483 SW 11 reference. For example, on a 402,
`Tn4BlockQuery(peer, 0x44, selector=129)` reads the DHW pump's
`pump_hours`; selector 0 reads the primary pump. Check that the field
is present before using it: an unsupported byte is not zero hours.
The firmware's [addressed block catalog](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-blocks.md)
lists the plant, thermostat, heat pump, schedule and snowmelt layouts.

For an addressed edit use `write_block()`. It reads the selected peer,
preserves all sibling bytes and flags, sends at most one update, and
requests a fresh report. For example, to change only the wake heating
setpoint on a thermostat:

```python
from tekmar_tn4 import NativeField, NativeWriteStatus, WritableBlock, celsius_to_dege

query = Tn4BlockQuery(peer, WritableBlock.HEATING_SETPOINTS)
result = await stream.write_block(
    port, query, {NativeField.WAKE: celsius_to_dege(20)}, source=source
)
if result.status is NativeWriteStatus.DIFFERENT and result.readback is not None:
    print(result.readback.require_report().decoded)  # Actual device value.
```

Values are native wire units, not universally degrees or percentages.
Use `tekmar-tn4 write-fields` offline to list the known block and field
names; the catalog is not a device capability advertisement. A missing
support bit or incomplete positional source prevents a write. An unchanged
value never sends an update. Only the requested fields are compared on
readback. A timeout after sending leaves the outcome unknown and does not
retry. The client serializes edits on the same port, but tN4 does not
lock out another device or a manual change.

When editing a device selected from a monitor snapshot, pass its
`DeviceIdentity` as `expected_identity` to the edit method. For example,
look up `state.identity(route.preferred)` after confirming that the route
has a preferred path. The edit reads block zero from that same physical
port. Missing or conflicting identity fields raise
`DeviceIdentityMismatchError` before any update. This verifies observed
identity fields; it does not distinguish two units with identical product
and revision numbers.

For Normal-mode controls built from a displayed report, see
[guarded configuration edits](configuration-edits.md). It covers reading
typed wire fields without I/O, comparing the operator's exact report,
and choosing a model-aware writer rather than editing arbitrary decoded fields.

The CLI previews the complete proposed frame by default. Block, thermostat,
scene-response and schedule edits use Normal mode without changing trace,
reporting or link-ACK settings. Add `--confirm` to apply an edit. The
gateway first rereads the full baseline from the same device. If a sibling
or the support mask changed, the result is `baseline_changed`: **nothing
was written**. If the gateway sees the target address taken or vacated
before transmission, it returns `target_moved`, also without writing.
Only a separate readback can produce `confirmed`. A link
ACK alone cannot. Use `--raw` explicitly for a Raw edit without this
gateway-side comparison. Neither path automatically repeats the update.

```bash
tekmar-tn4 write-fields 0x05
tekmar-tn4 write-block 2 0x12 3 0x05 wake=40 --tcp 192.0.2.10:3001 --json
```

For a thermostat, use `set-thermostat-target` or
`BridgeManagement(client).write_thermostat_target(port, peer, change)`
to edit a stored slot in physical units. Both default to preview. For example:

```bash
tekmar-tn4 set-thermostat-target 2 0x12 3 heat wake 21.5 --tcp 192.0.2.10:3001
```

`ThermostatTargetChange(ThermostatTarget.HEAT, TargetSlot.WAKE, 21.5)`
uses Celsius. Fan and humidity use percentages; fan 0 means Auto, humidity
0 means Off. Fan targets on 544/545/546 use ten-percent steps. The client
reads the destination's identity and complete target block. Floor, fan and
humidity edits also require the corresponding setup or sensor assignment.
An edit does not enable an output, change the operating mode or select a
different setback. A confirmed edit reads the target back; a missing support
bit, compact pre-write block or unrepresentable value cannot be written.
For a user editing a previously displayed mode or target, pass its
`expected_identity` and `expected_report` to the Python write method. The
fresh report must match the selected port, peer and complete block payload
before any update is sent. Capture timestamps need not match.

To read a single block without interrupting Normal operation (addresses
below are examples):

```bash
tekmar-tn4 read-block 2 0x12 3 0x71 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-block 2 0x12 3 0x38 --selector 3 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-block 2 0x12 3 0x00 --also-node 5 7 --tcp 192.0.2.10:3001 --json
```

`await BridgeManagement(client).read_block(port, query)` returns the peer's
full timestamped `Tn4Frame` on an open Normal session. It needs neither
tracing nor tHA reporting. Distinct ports can read concurrently; a second
read on an occupied port is rejected. Silence is a timeout, not an empty
block. Use `read_block_group(port, Tn4BlockQuery(Tn4Targets(subnet, mask), block))`
to read multiple peers with **one** on-wire request. Node 1 is bit 0;
node 31 is bit 30. The gateway waits ten seconds to send, then ten seconds
between distinct peer replies; duplicates never extend the wait. For a slow
line, allow over twenty seconds for the host's initial wait to cover both
windows. The host first allows one `timeout` interval for admission, including
any wait for an edit on that port and gateway negotiation. An acknowledged
read gets its own result window; each distinct part starts that window again.
A gateway expiry returns
the actual transmit outcome, any replies, and the remaining `missing_nodes`.
A host timeout or gateway control-queue drop is an error, not evidence of
device absence. Reads and edits
require the advertised `BLOCK_TRANSFERS` feature. They do not silently fall
back to Raw or to cached values.

Use `read-block --raw` to explicitly select Raw mode. In that mode,
`--ack` supplies link ACKs to valid incoming frames on that port and is
off by default. Only use that flag where the gateway should supply ACKs.

`send()` transmits once and waits for that port's terminal link result:
`ACK`, `REJECTED` before transmission, or `FAILED` during transmission.
A link ACK does not confirm an application change. A block read can still
succeed on a real report if the link ACK was missed; other send failures
raise `NativeTransmitError` with the underlying `TxResult`.
For block edits and snowmelt group changes, a bad frame ending, echo
mismatch, missed timing or unknown transmit failure does not prove the
device ignored the write. The client reads the device again, keeping the
original link result; it never repeats the write. A pre-send rejection or
loss of arbitration instead ends the edit without readback.

Different ports can send concurrently, without a capture consumer. A second
send on the same port raises `ProtocolError` until its previous result
arrives, even if the caller cancelled or timed out. There is no implicit retry.
`stream.read()` delivers native frames, invalid captures, and non-terminal
port errors in receive order. A slow consumer gets a `CaptureGap` with the
number of oldest records dropped by the host; set `capture_backlog` on
`bridge.stream()` to change the default of 512 records. A `GatewayTraceGap`
in the same stream identifies the affected ports and the total records lost
on the gateway. Watchers invalidate only those ports. A typed block or status
read interrupted by such a gap sets `capture_lost` and discards partial
replies. Timing-faulted frames remain visible in the trace but cannot confirm
a read or update device state. Per-port lifetime totals are also available
in `stream.diagnostics` after a clean exit. Base Raw has no gateway gap notice.

## Stage commands

Preview a staged heat demand request, start or end purge, or start or end
an on/off override. Choose one physical port, the native target subnet,
nodes 1 through 24, a stage bit and a raw output level (0 through 127,
not a percentage):

```bash
tekmar-tn4 stage-command start-purge 3 0xab --nodes 1 16 24 --stage 1 --output-level 117 --json
```

This preview does not connect. Add `--confirm` and a transport for an
intentional send. The gateway stays in Normal mode and reports the link
outcome of one attempt. A busy port rejects the operation, and a host
timeout leaves delivery unknown. Neither causes a retry. These commands
can change equipment outputs; use them only with a verified target and
observe actual plant telemetry separately. A link ACK does not confirm
that any selected device acted.

```python
from tekmar_tn4 import StageCommand, StageSelection

selection = StageSelection.from_nodes(0xAB, (1, 16, 24), stage=1, output_level=117)
tx = await manager.send_stage_command(3, StageCommand.START_PURGE, selection)
```

`None` means the gateway expired the command before transmission. For
an explicitly Raw session, build the same payload with
`Tn4Message.stage_command(command, selection, source=source, priority=0)`
and pass it to `stream.send`.

## Service frames

The 483 references define base layouts for CalibrationMode,
CycleLengthRequest, MixingModuleUpdate, NetworkTestMode and NetworkTestTime.
Build an exact frame with the corresponding `Tn4Message` constructor,
supplying the native source and priority. For example, this **encodes only**:

```python
from tekmar_tn4 import Tn4Address, Tn4Message

frame = Tn4Message.cycle_length_request(
    3, 0x20, source=Tn4Address(0x43, 7), priority=2,
)
print(frame.to_bytes().hex())
```

For an intentional transmit, call `await manager.send_service_frame(port, frame)`
on a Normal gateway advertising `NORMAL_SERVICE_FRAME`. It attempts the
frame once on the selected physical port without changing modes. An ACK
reports link delivery, not a device's acceptance. A result of `None`
means the request expired before starting.

The example uses synthetic wire values. The air-group ID is not a device
address, and neither an ACK nor a later AirGroupMasterStatus confirms that
the group applied the requested length. These layouts do not establish
the required source, valid mode codes, timer units or supporting models
for an installation. Normal mode accepts only the base layouts. An
extended mixing frame stays opaque past the base fields and requires an
explicit Raw send to preserve its full bytes.

## CLI

The package installs a `tekmar-tn4` command:

```bash
tekmar-tn4 gateway-info --tcp 192.0.2.10:3001
tekmar-tn4 timing --tcp 192.0.2.10:3001 --json
tekmar-tn4 discover --tcp 192.0.2.10:3001 --json
tekmar-tn4 dump --tcp 192.0.2.10:3001 --json
tekmar-tn4 dump --serial /dev/serial/by-id/usb-adapter
tekmar-tn4 monitor --tcp 192.0.2.10:3001
tekmar-tn4 --vendor request DeviceType address=1001 --tcp 192.0.2.10:3001 --json
```

On custom firmware advertising `LINK_TIMING`, `timing` reports the
longest gateway service phases and each port's last missed transmit
deadline. Use repeatable `--port` to limit the per-port results. The
equivalent Python reads are `BridgeManagement.link_service_timing()`
and `port_transmit_timing(port)`. They work without changing modes,
enabling trace, or sending on tN4.

Generic request/response calls and CLI requests awaiting a reply match the
address, setpoint group, and setback slot when the method echoes those fields.
Use `get_inventory_addresses()` to collect an entire inventory walk; a generic
request waits for just one matching response. A `CURRENT` setpoint request may
be answered with the active slot.

Direct serial usage requires the optional serial extra:

```bash
tekmar-tn4 gateway-info --serial /dev/serial/by-id/usb-adapter
```
