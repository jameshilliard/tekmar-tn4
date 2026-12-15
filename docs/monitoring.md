# Monitor device and gateway state

## Clients sharing the gateway

With custom firmware advertising `BridgeFeature.NORMAL_SUBSCRIPTIONS`, a Normal
session automatically announces a new random connection ID. This works with
a transparent bridge that broadcasts the gateway's output to every client;
clients do not need to see one another's writes.

```python
async with bridge.normal(select_mode=False) as client:
    if client.clients is not None:
        async for peers in client.clients.updates():
            for peer in peers:
                print(f"{peer.session_id:016x}", peer.role, peer.version, peer.local)
```

Use `client.clients.snapshot()` for a single view. The first view can be
empty until the gateway echoes the join. Each `LinkClient` carries a role
(`ClientRole` or another nonzero code), Python package version and local
receive time (`last_seen`, Unix seconds). The local entry is marked
`local=True`. The roster tracks the 256 most recently heard sessions;
an orderly close announces departure, and silent peers expire in 90 seconds.
Reconnecting creates a new ID and a new roster. No host or user names are
sent. Older clients, vendor mode, Raw and ROM ISP do not participate.

Use `await client.clients.query()` to prompt other clients to re-announce.
The result includes recent sessions and may miss late replies. Use
`updates()` for ongoing changes. The MCU answers a separate atomic query:

```python
from tekmar_tn4 import BridgeManagement

manager = BridgeManagement(client)
if client.clients is not None:
    for peer in await client.clients.query():
        print(peer.session_id, peer.wants)
    streams = await manager.subscriptions()
    print("MCU enabled:", streams)
    print("Clients request:", client.clients.requested)
```

`subscriptions()` reads the MCU's global selection. The gateway relays
announcements but stores no client IDs, timers or per-client subscriptions.
`requested` combines local needs with those of recently heard peers. Both use
`Subscriptions`: reporting, setbacks, block_cache, status_cache, presence,
trace_mask and error_mask. Bit n selects port n; bit 5 selects gateway
errors. Capabilities describe support, not the current selection.

The directory, trace and error watch contexts announce their streams
automatically. ReportingState and SetbackEnable updates retain the
corresponding request until disabled or disconnected. For a low-level
consumer, `async with client.clients.require(Subscriptions(trace_mask=1)):`
requests port 0 without enabling it. Overlapping scopes are combined.
Closing a scope or leaving the link does not switch off a stream.
When forwarding stock requests, wrap each connection's receive loop in
`async with client.clients.report_scope():` so its reporting requests end
with that connection. Re-establish scopes after reconnecting.

Presence uses the same serialized packet writer as other commands but
does not wait for an inventory walk or another outstanding reply. After a
failed announcement the next heartbeat or peer query sends current needs.
An acknowledged switch to Raw ends the current Normal session, including
pending requests. Reopen once the gateway returns to Normal to announce
a new session and restore the watches. No interrupted command is replayed.
Normal reconnects leave a gateway running in Raw mode alone. To deliberately
end an abandoned Raw session, use `bridge.normal(select_mode=True)` after
checking that the Raw operator has disconnected.
`bridge.diagnostics()` (also used by the `errors` and `timing` commands)
can attach in either mode without selecting a mode or changing link ACKs.

Before disabling a stream, replacing a mask or entering Raw, the client
requests fresh announcements, waits for its own echo and allows half a
second for peers to respond. It checks again just before writing. A
conflicting request or a truncated roster raises `SubscriptionConflictError`;
a missing echo aborts the change. This is best effort: a late or missed
reply, a simultaneous change or a nonparticipating client can escape
the check. The MCU does not enforce ownership.

The client matches Normal admissions and rejections by the entire echoed
request, including port and selector. Two simultaneous identical operations
are still indistinguishable. Do not retry a write whose outcome is unknown.

This is discovery, not access control or a write lock. Designate one writer
for shared settings and one updater. The [firmware handoff](firmware-management.md#shared-serial-links)
uses a separate update ID. An observing client stops sending, then reconnects
with the same endpoint to renegotiate and refresh state. Ordinary replies,
trace configuration and mode changes still share a physical link. See the
[wire exchange](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tpck-bridge.md#shared-uart-clients).

Negotiated custom connections assume the UART may be shared over serial
or TCP. A controller leaves reporting on when joining,
rediscovering or disconnecting. Trace and error watchers ask the gateway to
add their sources atomically, filter the resulting stream locally and leave
the combined selection enabled on exit. They require the
`ADDITIVE_SUBSCRIPTIONS` capability. Explicit stops affect everyone.

## Device presence

`tekmar-tn4 presence --tcp HOST:PORT` reads the custom gateway's Normal-mode
directory: last confirmed peer RX, alternate receive ports, and capacity
counters. No field-bus traffic or trace subscription is required.
Use `await BridgeManagement(client).presence.snapshot()` for an on-demand
reading, or `async with BridgeManagement(client).watch_presence() as updates`
for an initial snapshot and discoveries/returns. A later snapshot replaces
the whole directory. Last-heard times are seconds since **this** gateway boot.
Ordinary RX advances them without sending a UART event; request a snapshot
when an exact last-heard time is needed. Silence is not evidence of removal.

On a later `PresenceSnapshot`, discard cached controls and samples for each
path in `retired_paths`. With a `Tn4State`, call `state.forget(path)` for
each such physical address. Confirmed aliases that still exist do not count
as removals. The gateway verifies quiet devices with two read-only identity
requests before retiring them for inactivity. When only owned routes and
presence records can free the required space, the gateway can displace the
oldest other peer immediately. Retirement releases all the peer's blocks
and route counters, not its port totals.
A fresh connection starts with an empty retired set; replace previous state
from the new snapshots.

## Read the MCU's retained blocks

On custom firmware in Normal mode, `tekmar-tn4 block-cache --tcp HOST:PORT`
shows cache occupancy, missed reports and retained read-discovered changes.
Add `--rows` to include every cached payload. These are UART reads; they do
not scan the field bus, change a thermostat or enable tracing. An initial
observation or an unanswered device query is not a change.
Each retained difference has a `category`: `telemetry` includes sensor
samples and counters, `setting_candidate` identifies a possible change in
a settings block, and `other` covers unclassified blocks. This is a short
history, not the lifetime total or proof that a device skipped a report.

The gateway reads missing model-specific blocks in the background even with
no host connected. A connecting client need not start a separate field-bus
survey. Rows can arrive after the initial snapshot; an absent row is unknown,
not zero. See the firmware's
[cache reference](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/block-cache.md).

A client connecting to an already running gateway can start from its cache
and follow changes without polling the field bus:

```python
from tekmar_tn4 import BlockCacheSnapshot, BridgeManagement, CacheRemoval

async with BridgeManagement(client).watch_block_cache() as updates:
    async for update in updates:
        if isinstance(update, BlockCacheSnapshot):
            blocks = {r.slot: r for r in update.rows}
        elif isinstance(update, CacheRemoval):
            blocks.pop(update.slot, None)
        else:
            blocks[update.slot] = update
```

Both directory watchers check the MCU generation after 60 seconds without a
report so even a lost **last** delta is repaired. A matching generation
requires no row walk. A `CacheRemoval` retires one slot, not the peer.
Slots can be reused immediately for a different path, block or selector.
Drop the old row from secondary indexes as well. A generation gap, bulk
invalidation, UART read timeout or subscriber
overflow triggers a replacement snapshot; a disabled subscription is restored.
These are gateway-local operations, not field-bus polls or retries of device
writes. A closed transport still requires reconnecting. Closing the iterator does not
disable reporting for other attached clients. The snapshot is last reported
state, not proof a device is online or that a write was applied. See the
[firmware reference](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/block-cache.md)
for capacity limits and how to interpret read-discovered differences.

## MCU operating samples

On a custom gateway advertising `BridgeFeature.NORMAL_STATUS_CACHE`, await
`manager.status_cache.stats()` or iterate `manager.status_cache.rows()` for
last-observed values without transmitting on tN4. To subscribe:

```python
from tekmar_tn4 import CacheRemoval, StatusSnapshot

async with manager.watch_status_cache() as updates:
    async for update in updates:
        if isinstance(update, StatusSnapshot):
            by_slot = {row.slot: row for row in update.rows}
        elif isinstance(update, CacheRemoval):
            by_slot.pop(update.slot, None)
        else:
            by_slot[update.slot] = update
```

A snapshot **replaces** prior rows. Each row carries a source path, uptime
timestamp and typed tN4 message. `row.capture_gap` marks possible loss
since observation. `row.predates_return` marks a sample not reconfirmed
since that peer returned after silence. Both can be true. Snowmelt replies are
merged per key. Identical reports refresh the MCU timestamp silently; read
the directory again for its current timestamp. A cache hit is not a fresh
device read or a command confirmation.

### Rebuild device state without trace

Use one `Tn4Cache` per gateway connection. Consume both watchers concurrently;
their snapshots can arrive in either order. Each call returns the paths to
redisplay. The two directories are independent, not an atomic snapshot.
Withdrawal or replacement of a known identity retires the previous route's
operating samples. An identity delta also retires the old device's other
blocks. Applications with a parallel live reducer can pass
`live_identity=state.identity` to `apply_blocks` to check the first cached
identity against the observed device.

```python
import asyncio
from tekmar_tn4 import Tn4Cache

cache = Tn4Cache()

async def follow(watcher, apply):
    async with watcher() as events:
        async for event in events:
            for path in apply(event):
                redisplay(path, cache.state)

async with asyncio.TaskGroup() as tasks:
    tasks.create_task(follow(manager.watch_block_cache, cache.apply_blocks))
    tasks.create_task(follow(manager.watch_status_cache, cache.apply_status))
```

Call `cache.forget(path)` for each retired presence path. `cache.state` uses
the same typed accessors as live `Tn4State`, including separate heating and
cooling channels. `cache.blocks` and `cache.operating` retain the directory
rows; suspect and pre-return samples are excluded from the derived view.
Frames marked `from_cache` are normalized, not captures or edit baselines.
Block times are unknown (zero); operating times have one-second resolution.
Same-second ties are deterministic, not guaranteed capture order.

For thermostats, `climate.room_temperature_f` prefers operating telemetry
over the onboard room input. `climate.heat_stage1_active` prefers a local
W1 relay labeled by I/O discovery on the 532 or 553, not heat demand.
The original sensor and relay block readings remain independently available.

### Directory details

For I/O, `row.io_report` and `row.decoded` include the last compatible
discovery label and channel count when retained. `row.message` still
contains only the most recent report, including any wire extension.
Type changes, capture gaps and peer returns invalidate metadata for
subsequent values.

Use `stats.used` for row counts. The directory's `capacity` bounds cursor
IDs, not the number of records you can expect to retain. Inventory, counters,
presence, blocks and operating samples share a contiguous SRAM pool.
The operating directory reports its total size in `stats.arena_capacity`.
For either directory, `stats.payload_capacity - stats.payload_used` gives
free bytes at sample time. Record sizes include metadata. Never add the
two byte capacities; they include the same free space.
On exhaustion the gateway evicts retained records to admit new ones;
apply removals to the affected directory and replace it on a new snapshot.
`stats.families` breaks down occupied slots into snowmelt, I/O, air,
demand, plant, line and other reports. `stats.evictions` counts reclaimed
slots, while `stats.missed_reports` counts incoming samples that did not
fit. Both counters are cumulative for the current boot.

The gateway independently verifies the ten `read-status` services on
applicable lines and endpoints, even after a recent broadcast. On lines
with a confirmed 532 or 553 it can also refresh stage heat demand once
per pass. One refresh can elicit reports from multiple thermostats. Keep
each source, water subnet and stage separate. This is an autonomous read,
not a new single-reply service. Normal TX traces label these reads and
trusted block verification reads `TraceOrigin.SWEEP`. Even with no misses, a listen-only row
may be absent until its first announcement. See the firmware's
[status request coverage](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/status-cache.md#status-request-coverage)
for which values can be refreshed independently.

## Status services

Use `read-status` for one service or `NativeMonitor` for a continuing observation.

Status services are `outdoor`, `wwsd`, `zone-sync`, `clock`, `master`,
`io-discovery`, `io-channel`, `humidity`, `snowmelt` and `gateway-access`
(read-only access status).
All ten `read-status` services default to the gateway's existing Normal
session. They do not enable trace or change reporting. In Python use
`BridgeManagement(client).read_status(port, query, peer=peer)` or
`read_snowmelt_status(port, peer, keys=...)` on that manager. Reads on
different ports can overlap. A concurrent block or status read on the same
port is rejected. Use the subcommand's `--raw` only for an explicitly Raw
session, custom request source or link-ACK controls. A Raw snowmelt
`--all-keys` scan requires `--ack` on its port; the observed 654 did not
finish its multi-frame reply without it. Normal mode supplies that ACK.

For humidity, omit the CLI selector to address a thermostat with both 486
node masks (`NativeStatusQuery.humidity_for_node(subnet, node)`). Passing a
single selector retains the 483 five-byte query. For constructing a native
indexed block request, `Tn4BlockQuery.request_compact(source)` uses the
486 short selector when its layout is known; ordinary reads keep their
existing wire format.

In Normal mode the gateway returns every matching part followed by its link
outcome and completion status. A gateway deadline returns the partial batch;
host timeout, lost serial connection or gateway output overflow are errors,
not evidence that the peer is absent.
The gateway starts its reply window after transmitting and renews it when a
multipart reply covers a new requested key or channel. The Normal
`read_status` timeout bounds each wait for a part or the terminal, not the
total length of a reply train. Allow at least 20 seconds plus transport
latency for the initial wait; the default is 25 seconds. In Raw mode the
host sets a single deadline for queueing, transmission and replies. This
also applies to Raw block reads. A queued read that expires before sending
returns `expired_unsent=True` and will never transmit. If the read was
submitted but its link result is outstanding, `transmit_pending` is true;
the port remains occupied until the real terminal result arrives.
Active `dump` also requests the six shared
line services once per responding port; use `--no-line-status` to skip them.
`read_native_snapshot(..., include_line_status=True)` does the same.
`stream.read_status(port, query, source=source, peer=peer)` returns a
`NativeStatusBatch` with the link result, actual reporting source, and
fresh frames. Without an explicit peer it follows the first matching
source. Keys may arrive out of order or in several frames. Missing keys
and a link ACK without a report never constitute a complete answer.
Partial data are available even when the CLI exits with status 1. These
commands do not change device settings or enable a snowmelt group.

In Raw mode, frames received before the request's completed TxResult
remain available to passive listeners but cannot satisfy an active read
or confirm a write.

### When there is no full status query

**Plant readings.** `read-status master` discovers a master, not its
current supply temperature, target or pump output. Use the responding
frame's source for addressed reads, not a loop subnet in its payload.
Follow the status cache for actual master and plant reports.

**Thermostat measurements.** A 532 or 553 can report its room average
and equipment outputs in addressed blocks. For example, for a thermostat
on port 2 at subnet `0x12`, node 3:

```bash
tekmar-tn4 read-block 2 0x12 3 0x15 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-block 2 0x12 3 0x1b --tcp 192.0.2.10:3001 --json
```

Use only supported fields. Block `0x15` reports the room average, which
can differ from the onboard sensor. The first heat output in `0x1b` can
be off while demand is on. Keep the two readings separate from the last
[air-group member report](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/tn4-blocks.md#comparing-blocks-with-air-group-status);
neither refreshes its demand, schedule or active target.

### I/O channels

I/O discovery, explicit channel replies and unsolicited changes are
separate from block reads. For example, with reporter `0x12:3` on port 2
and I/O payload address `0x43:0xa5`:

```bash
tekmar-tn4 read-status io-discovery 2 0x43 0xa5 --peer 0x12 3 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-status io-channel 2 0x43 0xa5 7 --peer 0x12 3 --tcp 192.0.2.10:3001 --json
tekmar-tn4 read-device 2 0x12 3 --io-endpoint 0x43 0xa5 --tcp 192.0.2.10:3001 --json
```

Keep both I/O address bytes exactly as reported; do not convert the node
to a block bitmap or derive it from a thermostat display address. The
same channel number can exist on multiple endpoints, peers and physical
ports. The CLI's `dump` and `read_native_snapshot` query endpoints seen
during discovery or explicitly supplied in `NativeDevice.io_endpoints`.
If a fresh identification reply establishes an unlocked 553 with no known
endpoint, the scan tries its wire address once. A node-zero I/O reporter
needs no block request. Other models and locked 553 nodes still require
an observed or explicit I/O endpoint.

On a 532 J1234, explicit discovery returned the same six labels as a
553. An advertised label does not prove a terminal is wired. Identify
the channel by its reported type and ID. For instance, a `w1` relay
can provide an independent check of the first heat output in block
`0x1b`, not of heat demand. On a 553 with `s2` assigned to outdoor
temperature, block `0x18` can provide the local sensor reading even
when `read-status outdoor` gets no line report.

Start a live watch of a known endpoint without waiting for an I/O change:

```bash
tekmar-tn4 watch-native --io-endpoint 2 0x12 3 0x43 0xa5 --tcp 192.0.2.10:3001 --json
```

The first three fields are the reporting path, not the payload endpoint.
Repeat the option for more endpoints or add `--device` for more paths. In
Python use `watch_native(stream, [path], io_endpoints={path: (endpoint,)})`.
Each supplied pair seeds one read. A reply must match both the source and
the two payload bytes. If there is no matching directory, the summary
lists the endpoint as incomplete; it does not create empty channels or
poll. A capture gap or move invalidates the previous evidence. This option
is only for active watches with I/O discovery enabled.

`frame.io_report` provides the typed value, raw type ID and all six
discovery label bytes. `label_text` removes NUL bytes and exposes a
nonempty printable ASCII label when present; it is not the model's
terminal name. `IoDirectory.from_batch(answer)` describes one discovery
exchange. `state.io_directory(path, endpoint)` combines live observations;
a complete, source-matched discovery can retire missing channels, but a
partial scan or silence cannot. A newer change seen during a scan wins.
Stream frames have a connection-local `capture_index` in addition to the
gateway's millisecond timestamp. The live watcher uses receive order, so
two reports in the same timestamp tick cannot reverse a channel update.
A gateway trace gap invalidates routes and pending readbacks only on the
ports in its mask. A host capture gap has no port information and
invalidates every observed route. Address moves and identity replacements
invalidate the affected paths. A board-terminal name is not a discovered
label or proof of an output. These services do not include a generic
I/O channel write.

An active `watch-native` discovers the first time it sees an I/O endpoint
and can rediscover when a later report supplies a new channel, type or count.
It can also start from fresh 553 identification without an I/O announcement.
Without explicit device paths it prefers the port claiming the full subnet;
a sole observed path with no conflicting master announcement also works.
An ambiguous route needs more evidence or an explicit path. Silence never
creates channels or starts periodic discovery.
On each port, identity, mode and I/O discovery run ahead of bulk
configuration reads without interrupting a request already on the wire.
For a partial directory, it can send one explicit read per missing ID from
a previously complete directory on that route, or from a known model's
local terminal layout when the advertised count and observed IDs agree.
Each missing ID must reply on the same port, reporter and payload endpoint.
A completed send without a reply leaves that channel unknown but does not
hide later channels. An incomplete frame or a missing transmit result stops
the follow-up reads. The host does not infer IDs from a count alone,
reissue the directory, or drop old channels based on a supplemented result.
`--no-io-discovery`
keeps I/O observation passive while other requested reads continue.

`read_native_snapshot` applies the same recovery after a matching identity
read. For a single endpoint, call `read_io_directory(reader, port, endpoint,
peer=address, identity=identity)` with a confirmed identity, or supply a
previously complete `before=` directory. The returned `IoDirectoryRead`
keeps the original discovery and individual follow-ups separate. A direct
reply can complete channel coverage, but does not supply a discovery label
or per-channel count. Unknown labels stay unknown; a live watch can retain
a previously reported label for the same channel type.

### Watch several devices on one connection

With no `--device`, `watch-native`
automatically identifies peers that report on its captured ports. Repeat
`--port` to limit the watch to specific physical lines. It reads identity
at the observed address and does not merge copies on different ports even
when their products and revisions match. When Normal firmware supports
subnet discovery, a fresh, unambiguous MasterPresent header also prompts
one bitmap request for identity on that port and subnet. Quiet peers can
answer without first sending telemetry. A link outcome is not an inventory;
silence or repeated headers do not restart the scan. A capture gap retires
the affected scan; new master evidence can start another. Fixed-path, Raw
and passive watches do not send these automatic subnet probes.
A node-zero report can supply telemetry but has no addressed block slot.
Use `--device` instead to explicitly watch a path, even before it speaks.
Ordinary monitoring never sends a setting update.

For a snowmelt control the watcher
requests the missing status keys for that application, while continuing to
receive other devices' reports. After an incomplete request, a new valid
report from either role can prompt a retry to the configured primary role.
With the same keys still missing it waits five more reports, matching the
483's retry cadence. A complete profile and a silent controller generate
no retries. There is no timer poll. The final summary shows unanswered
blocks, link outcomes and which keys the latest status requests received.

```bash
tekmar-tn4 watch-native --port 0 --port 2 --duration 60 --tcp 192.0.2.10:3001 --json
tekmar-tn4 watch-native --device 0 0x14 6 --device 2 0x12 3 --duration 60 --tcp 192.0.2.10:3001 --json
```

Schedule-capable devices read their local assignment first. A 033 timer
reads the Wake header for each of its four slots instead. The watcher
requests calendar rows only from confirmed owners and only for active
events. A native `2F7` role change invalidates the affected assignment and
rows; ordinary phase changes and countdowns update the live signal without
sending a request. An addressed schedule write invalidates its destination
but is never treated as a readback. After a missing setup reply, a new
role announcement can prompt one retry. Use `--no-schedules` to omit calendar
reads and output.

`state.climate(path).adjustments` separates stored heat, cool, floor, fan,
humidify and dehumidify tables from live air, fan/duct, slab and RH reports.
`NativeClimate.active_air_target` is the target supplied by the latest
eligible master/member status: heat or cool, setback selector, raw byte and
Celsius. It is `None` when that frame supplies no eligible target, and
`celsius` is `None` for an explicit FF. It does not overwrite a stored
schedule slot. `air` is the latest complete master or member report.
`air_channels.heat` and `.cool` retain the latest sample and source frame
for each observed channel within the same group and role. An unreported
channel is unknown, not disabled. A group or role change does not carry
over older samples, and address changes and capture gaps invalidate them.
Each channel has its own capture timestamp; these readings need not have
been sampled simultaneously.

Read a stored slot with `adjustments.table(ThermostatTarget.HEAT)`, then
`table.value(TargetSlot.WAKE)` (Celsius or percent) or `table.raw(...)`.
A missing table is not a table of zeros. The floor table can report a maximum;
the four room-limit tables and two floor-limit tables expose only supported
bytes by slot. The 486 lists the floor limits for models 552, 553, 554 and
557; a device can still return a zero support mask.
An addressed update or a changed active target triggers a targeted read;
sensor fluctuations and fan cycling do not. Select `--no-thermostat-targets`
to skip these extra reads. Passive mode still decodes any observed table.
An RH reading does not establish that humidification or dehumidification is
installed, and fan output states are not ventilation percentages.

For a setpoint controller, `state.setpoint_control(path)` separates the live
`22F` status from stored targets and group assignment. Status retains relay,
enable, direction, demand, reason codes and raw words even for an unidentified
source. On an identified 161/162, `control.readings` presents the live target
and first sensor in Fahrenheit only when the application was known at receipt.
The 483 uses E for live DHW and H for other applications. The second sensor
stays raw. A later setup change never reinterprets an old sample.

The watcher reads application setup, operating parameters, override time and
the selected primary target table. All **stored** target words use H, including
DHW. The optional wake/sleep table is not assumed; a six-byte floor table
has no reported maximum. `--no-setpoint-settings` skips these reads.
`snapshot.setpoint_controls` exposes configuration from a block scan, not
a synthetic live status: there is no known request for a fresh `22F`.

The library equivalent is `await watch_native(stream, ports=(0, 2), on_change=callback)`.
Pass explicit `paths` instead of `ports` to watch a fixed set of addresses.
An automatic watch follows TakingAddress on the same wire without moving
old measurements to the new address. A trace gap retires only affected
routes; fresh reports can discover replacements.
If a Normal read is refused as busy, only that port waits for the previous
operation's terminal report before reconsidering the queued read. A read
that was already admitted is not replayed after a host response deadline.
If the terminal is missing, the watcher checks
`await manager.active_operation_ports()` once a second. This reads the
gateway only. An idle slot allows further work but does not establish
the missing result. Recovery is bounded to 25 seconds; on timeout the
monitor reconnects. Other ports continue receiving and reading throughout.
Set `stale_after=seconds` (CLI `--stale-after`) to discard a path after
that much silence on the connection. Unchanged frames renew the interval;
expiry neither sends a probe nor claims the device has been removed.
Without this option, silence alone does not invalidate the latest sample.

For a long-running application that owns the connection, run
`NativeMonitor(endpoint, ports=(0, 2)).run()` as a task. The monitor opens
an already-running Normal gateway, discovers reporting peers, and rebuilds
state on reconnect without flashing or replaying an operation. Consumers
can wait on its coalesced revisions:

```python
import asyncio

from tekmar_tn4 import GatewayEndpoint, NativeMonitor

monitor = NativeMonitor(GatewayEndpoint.tcp("192.0.2.10", 3001))
async with asyncio.TaskGroup() as tasks:
    observer = tasks.create_task(monitor.run())
    revision = -1
    try:
        while True:
            revision = await monitor.wait_for_change(revision)
            print(monitor.state.thermostats)
    finally:
        observer.cancel()
```

`monitor.management` is the shared command channel, or `None` when
disconnected. Fetch it again after reconnect rather than retaining an
outdated handle. Connection loss invalidates the old observations; a
firmware that explicitly rejects the required protocol is not retried.
If no peer trace arrives for `idle_check_interval` (15 seconds by default),
the monitor checks the gateway's trace subscription on the host link. This
detects a gateway reboot even when the USB adapter or TCP bridge stays
connected. A missing subscription or response makes the monitor discard
the old state and reopen the link without trying to restore the old trace
mask on the lost session. This check never sends on a tN4 line, including
when the monitor is passive. A normal stop leaves the shared selection
in place on both serial and TCP.
An active monitor also checks a port when its first addressable peer is
observed without a MasterPresent header. The one MasterQuery uses the
same per-port queue as other reads; a quiet line does not cause polling.
Inventory consumers can wait for `state.port_subnets_checked(port)`
before registering peers. A fresh header establishes the claimed subnet.
A query that completed transmission with no reply permits an unclaimed,
port-scoped view but does not prove a subnet or absence of a master. An
unsent query, timeout, or reply missing from the ordered trace does not
settle the port. Trace loss invalidates this evidence on affected ports;
reconnecting starts a fresh check.

The synchronous callback receives `(path, state)`. Use
`state.snowmelt(path)`, `state.climate(path)`, `state.schedule(path)`,
`state.water_source(path)` or `state.plant_registers(path)` to
obtain an immutable snapshot. `source=None` (CLI: `--passive`) sends no
requests; link ACKs remain off unless explicitly enabled on a port. A
finite active watch lists missing identities, modes, thermostat blocks, calendar
data, plant registers and snowmelt keys and returns status 1 for incomplete
coverage. In automatic discovery, the first valid MasterStatus or
PlantLoopStatus on a port without its own MasterPresent map prompts one
read-only MasterQuery. A missing or empty answer does not start a poll.
Only a received peer frame provides the map. Reconnect, trace loss, or
withdrawal of the last claim on a port allows the next loop report to
trigger another query. This keeps existing connections to running gateways
useful even when the startup announcement was missed. Fixed-path watches
do not broadcast this query. `--no-plant-settings` skips these discovery
queries and addressed plant register reads without hiding observed reports.

When several ports are known to belong to the same network,
`state.device_routes(ports=(0, 3))` groups observations with the same full
subnet and logical node. Use `watch-native --shared-network --port 0 --port 3`
to emit these route changes alongside the physical trace-derived state.
MasterPresent headers provide the local subnet even when their payload is
empty. A unique matching port with a locally observed identity is preferred;
competing claims or incompatible identities leave the route unresolved.
Only a single-port scope can select an observed path without a master claim.
Measurements and settings stay on their original paths. This view does not
prove a unit's serial identity or replace fresh addressed validation before
a write.

`state.schedule(path).signals` retains the reported current and next phases
per advertised system. These are not proof that a device owns a table or that
a member uses that phase locally. Use `state.system_schedule(n, ports=(0, 3))`
for ports known to share a network. It selects only the preferred path's
schedule and keeps unverified master claims in `unresolved_masters`. An
unverified distinct claim or multiple confirmed masters leaves `owner`
unset. Use `state.schedule_directory.system(n, ports=(port,))` for physical
observations without route selection. Calendar rows are never combined
across ports. Missing rows are unknown, not disabled. Passive rows expose
their `report` without inventing a transmit result.

## Home Assistant integration shape

With custom firmware, run one `NativeMonitor` per config entry in Normal
mode. `await monitor.wait_for_change(revision)` provides push notifications
for new observations and connection loss. Read `monitor.state` for the
current native snapshot and use `monitor.management` for explicit, guarded
device actions on the same connection. Cancel the monitor task when unloading
the entry. The monitor does not flash the gateway or change its bridge mode.

For explicitly selected stock firmware, create a
`TekmarTn4Controller` during config-entry setup and use its callbacks to feed a
push-only `DataUpdateCoordinator`:

```python
client = TekmarTn4Client.tcp("192.0.2.10", 3001)
controller = TekmarTn4Controller(client)
controller.add_listener(coordinator.async_set_updated_data)
snapshot = await controller.start()
```

For setup validation and one-shot inspection, integrations can still perform a
direct discovery/runtime poll:

```python
async with TekmarTn4Client.tcp("192.0.2.10", 3001) as client:
    discovery = await client.discover()
    snapshot = await client.poll_runtime(discovery)
```
