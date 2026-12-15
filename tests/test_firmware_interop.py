"""Exercise the public client against the pinned production ARM firmware."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import unittest
from calendar import Day
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, time
from pathlib import Path
from typing import TYPE_CHECKING

from tekmar_tn4 import (
    AddressFields,
    AvailableInfo,
    BlockCacheSnapshot,
    BridgeClient,
    BridgeFeature,
    BridgeManagement,
    BridgeMode,
    CachedBlock,
    CachedStatus,
    ConnectionClosedError,
    DeviceIdentity,
    DeviceIdentityMismatchError,
    ErrorSource,
    FirmwareInfo,
    FirmwareTarget,
    GatewayEndpoint,
    IoDirectory,
    IoEndpoint,
    LineBroadcast,
    LocalScheduleOverride,
    NativeField,
    NativeInventory,
    NativeScene,
    NativeSnapshot,
    NativeStatusQuery,
    NativeWriteStatus,
    PeerBusErrors,
    PeerBusEvents,
    PeerLinkCounters,
    ProtocolError,
    RoomLimit,
    RxFlag,
    SceneResponse,
    SceneSetup,
    ScheduleBinding,
    ScheduleChange,
    ScheduleCycle,
    ScheduleEvent,
    ScheduleSetupChange,
    ScheduleTarget,
    SensorSlot,
    SetpointApplication,
    SetpointSlot,
    SetpointTargetChange,
    SnowmeltApplication,
    SnowmeltBlock,
    SnowmeltGroupStatus,
    SnowmeltKey,
    SnowmeltOperatingState,
    SnowmeltOperation,
    SnowmeltTimerSetting,
    StageCommand,
    StageSelection,
    StatusRequest,
    StatusSnapshot,
    TargetSlot,
    TekmarTn4Controller,
    ThermostatMode,
    ThermostatSensorMonitor,
    ThermostatTarget,
    ThermostatTargetChange,
    Tn4Address,
    Tn4BlockQuery,
    Tn4Frame,
    Tn4Message,
    Tn4Path,
    Tn4State,
    TraceOrigin,
    TracePacket,
    TraceTx,
    TrpcMethod,
    TxStatus,
    WaterDetection,
    WritableBlock,
    read_io_directory,
    read_thermostat_sensors,
    read_weekly_schedule,
    watch_native,
)
from tekmar_tn4.native_scene import scene_response_fields
from tekmar_tn4.wire_trace import observe_bridge_packets

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from tekmar_tn4 import NormalPeerCapture, Packet, TekmarTn4Client

type ScheduledReply = str | tuple[int, str]
type Exchange = tuple[int, str, tuple[ScheduledReply, ...]]
_IMAGE = os.environ.get("TEKMAR_TEST_FLASH_IMAGE")
_EMULATOR = Path(__file__).resolve().parents[1] / "firmware" / "tests" / "smoke.py"


async def _uart_step(
    incoming: asyncio.StreamReader,
    outgoing: asyncio.StreamWriter,
    program: asyncio.StreamReader,
    control: asyncio.StreamWriter,
) -> None:
    while True:
        try:
            async with asyncio.timeout(0.002):
                data = await incoming.read(4096)
            if not data:
                return
        except TimeoutError:
            data = b""  # Advance bus timers while the client awaits a reply.
        control.write(data.hex().encode("ascii") + b"\n")
        await control.drain()
        row = await program.readline()
        if not row:
            msg = "firmware emulator stopped before the client closed the UART"
            raise RuntimeError(msg)
        reply = bytes.fromhex(row.decode("ascii"))
        if reply:
            try:
                outgoing.write(reply)
                await outgoing.drain()
            except ConnectionError:
                # A shared gateway can keep reporting after a client leaves.
                return


@asynccontextmanager
async def _serve_endpoint(
    program: asyncio.StreamReader,
    control: asyncio.StreamWriter,
) -> AsyncIterator[GatewayEndpoint]:
    accepted: asyncio.Queue[
        tuple[asyncio.StreamReader, asyncio.StreamWriter] | None
    ] = asyncio.Queue()

    def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        accepted.put_nowait((reader, writer))

    async def serve() -> None:
        while (connection := await accepted.get()) is not None:
            reader, writer = connection
            try:
                await _uart_step(reader, writer, program, control)
            finally:
                writer.close()
                with suppress(ConnectionError):
                    await writer.wait_closed()

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    endpoint = GatewayEndpoint.tcp("127.0.0.1", server.sockets[0].getsockname()[1])
    async with server, asyncio.TaskGroup() as tasks:
        tasks.create_task(serve())
        try:
            yield endpoint
        finally:
            server.close()
            accepted.put_nowait(None)


@asynccontextmanager
async def _emulated_endpoint(
    script: Sequence[Exchange],
) -> AsyncIterator[GatewayEndpoint]:
    uv = shutil.which("uv")
    assert uv is not None and _IMAGE is not None
    process = await asyncio.create_subprocess_exec(
        uv,
        "run",
        "--script",
        str(_EMULATOR),
        "--client-port",
        _IMAGE,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    try:
        program, control = process.stdout, process.stdin
        assert program is not None and control is not None
        async with asyncio.timeout(60):
            control.write(json.dumps(script).encode("ascii") + b"\n")
            await control.drain()
            assert await program.readline() == b"\n", "emulator did not boot"
            async with _serve_endpoint(program, control) as endpoint:
                yield endpoint
            control.close()
            await control.wait_closed()
            assert await process.wait() == 0, "firmware bus script did not complete"
    finally:
        if process.stdin is not None:
            process.stdin.close()
        if process.returncode is None:
            # uv starts a child that inherits the emulator's control pipes.
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()


@asynccontextmanager
async def _emulated_bridge(script: Sequence[Exchange]) -> AsyncIterator[BridgeClient]:
    async with _emulated_endpoint(script) as endpoint, endpoint.connect() as wire:
        bridge = BridgeClient(wire)
        await bridge.identify()
        yield bridge


@asynccontextmanager
async def _gateway_client(script: Sequence[Exchange]) -> AsyncIterator[TekmarTn4Client]:
    async with (
        _emulated_bridge(script) as bridge,
        bridge.normal(select_mode=False) as client,
    ):
        yield client


@asynccontextmanager
async def _gateway(script: Sequence[Exchange]) -> AsyncIterator[BridgeManagement]:
    async with _gateway_client(script) as client:
        yield BridgeManagement(client)


def _block(
    port: int,
    route: str,
    block: str,
    reply: str,
    selector: str = "00",
) -> Exchange:
    return port, f"6d70000b {block} {route} {selector}000000", (reply,)


_THERMOSTAT = Tn4Address(0x23, 5)
_SNOW = Tn4Address(0x14, 3)
_PLANT = Tn4Address(0x2A, 8)
_SETPOINT = Tn4Address(0x31, 7)


@unittest.skipUnless(_IMAGE, "set TEKMAR_TEST_FLASH_IMAGE to run the ARM interop suite")
class FirmwareInteropTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_host_tracks_requests_until_last_release(self) -> None:
        async with _gateway_client(()) as client:
            manager = BridgeManagement(client)
            assert client.clients
            before = await manager.subscriptions()
            self.assertFalse(client.clients.requested.status_cache)
            async with manager.watch_status_cache() as updates:
                first = await manager.subscriptions()
                self.assertTrue(client.clients.requested.status_cache)
                self.assertEqual(first, before)
                await anext(updates)
                assert (await manager.subscriptions()).status_cache
                with self.assertRaisesRegex(ProtocolError, "still requested"):
                    await manager.status_cache.set_reporting(enabled=False)
            after = await manager.subscriptions()
            self.assertFalse(client.clients.requested.status_cache)
            self.assertTrue(after.status_cache)
            await manager.status_cache.set_reporting(enabled=False)
            assert not (await manager.subscriptions()).status_cache

    async def test_snow_status_is_cached_before_subscribing(self) -> None:
        query = NativeStatusQuery(StatusRequest.SNOWMELT, bytes.fromhex("11021922"))
        peer = Tn4Address(0x14, 31)
        script = (
            (2, "17f00004 11021922", ("57e147c5 1901190200", "57e147c5 1901220006")),
            (2, "17f00004 11021922", ("57e147c8 1902190200220106",)),
        )
        async with _gateway(script) as manager:
            await manager.read_status(2, query, peer=peer)
            async with manager.watch_status_cache() as updates:
                snapshot = await anext(updates)
                assert isinstance(snapshot, StatusSnapshot)
                assert {r.message.payload for r in snapshot.rows} == {
                    bytes.fromhex("1901190200"),
                    bytes.fromhex("1901220006"),
                }
                await manager.read_status(2, query, peer=peer)
                delta = await anext(updates)
                assert isinstance(delta, CachedStatus)
                assert delta.message.payload == bytes.fromhex("1901220106")
                assert delta.generation == snapshot.generation + 1
            stats = await manager.status_cache.stats()
            assert stats.reporting
            assert stats.arena_capacity == 22532
            assert (stats.used, stats.families.snowmelt, stats.payload_used) == (
                2,
                2,
                18,  # two inline snow words in nine-byte records
            )
            blocks = await manager.block_cache.stats()
            assert stats.payload_capacity - stats.payload_used == (
                blocks.payload_capacity - blocks.payload_used
            )

    async def test_io_discovery_and_value_share_one_cache_slot(self) -> None:
        script = (
            (3, "1f600002 2305", ("1f52314d 2305 0001 773100000000 01 0000",)),
            (3, "1f400003 230500", ("1f323146 2305 00 01 0100",)),
        )
        async with _gateway(script) as manager:
            for channel in (None, 0):
                query = NativeStatusQuery.io(0x23, 5, channel)
                await manager.read_status(3, query, peer=_THERMOSTAT)
            stats = await manager.status_cache.stats()
            assert (stats.used, stats.families.io, stats.payload_used) == (1, 1, 22)
            assert stats.evictions == stats.missed_reports == 0
            (row,) = [item async for item in manager.status_cache.rows()]
            assert row.message.message_id == 0x1F3
            assert row.message.payload == bytes.fromhex("230500010100")
            assert row.decoded["label_text"] == "w1"
            assert row.io_report is not None and row.io_report.active

    async def test_late_master_map_resyncs_already_cached_routes(self) -> None:
        path = Tn4Path(3, 0x45, 31)
        master = NativeStatusQuery(StatusRequest.MASTER)
        identity = "6e7457c9 00003f a79601 b60402"
        script = (
            (3, "3f700000", ("7ff457c2 4556",)),
            (2, "3f700000", ("7ff567c0",)),
            _block(3, "45 00000040", "0000", identity),
            _block(2, "45 00000040", "0000", identity),
            (2, "3f700000", ("7ff567c2 4556",)),
        )
        async with _gateway(script) as manager:
            for port in (3, 2):
                await manager.read_status(port, master)
            for port in (3, 2):
                await manager.read_block(port, Tn4BlockQuery(path.address, 0))
            async with manager.watch_block_cache() as updates:
                before = await anext(updates)
                assert isinstance(before, BlockCacheSnapshot)
                assert {r.path.port for r in before.rows} == {2, 3}
                await manager.read_status(2, master)
                async with asyncio.timeout(10):
                    after = await anext(updates)
                assert isinstance(after, BlockCacheSnapshot)
                assert [r.path for r in after.rows] == [path]
                assert after.generation > before.generation

    async def test_forwarded_block_updates_the_direct_cache_row(self) -> None:
        path = Tn4Path(3, 0x45, 31)
        identity = "6e7457c9 00003f a79601 b60402"
        script = (
            (3, "3f700000", ("7ff457c2 4556",)),
            (2, "3f700000", ("7ff567c2 4556",)),
            _block(3, "45 00000040", "1400", "6e7457c4 140002 00"),
            _block(2, "45 00000040", "1400", "6e7457c4 140002 00"),
            _block(3, "45 00000040", "0000", identity),
            _block(2, "45 00000040", "0000", identity),
            _block(2, "45 00000040", "1400", "6e7457c4 140002 01"),
            _block(3, "45 00000040", "1400", "6e7457c4 140002 01"),
        )
        async with _gateway(script) as manager:
            for p in (3, 2):
                await manager.read_status(p, NativeStatusQuery(StatusRequest.MASTER))
            for block in (0x14, 0):
                for p in (3, 2):
                    await manager.read_block(p, Tn4BlockQuery(path.address, block))
            stats = await manager.block_cache.stats()
            directory = await manager.presence.snapshot()
            routes = [d for d in directory.devices if d.path == path]
            assert len(routes) == 1 and routes[0].ports == {2, 3}
            assert not any(d.path == Tn4Path(2, 0x45, 31) for d in directory.devices)
            assert (stats.used, stats.payload_used, stats.alias_groups) == (2, 21, 1)
            async with manager.watch_block_cache() as updates:
                initial = await anext(updates)
                assert isinstance(initial, BlockCacheSnapshot)
                assert {r.path for r in initial.rows} == {path}
                query = Tn4BlockQuery(path.address, 0x14)
                await manager.read_block(2, query)
                delta = await anext(updates)
                assert isinstance(delta, CachedBlock)
                assert delta.path == path and delta.message.decoded["units"] == 1
                await manager.read_block(3, query)
                stats = await manager.block_cache.stats()
                assert stats.generation == delta.generation

    async def test_late_cache_subscriber_and_read_discovery(self) -> None:
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            _block(3, "23 10000000", "1400", "6e723144 140002 00"),
            _block(3, "23 10000000", "1400", "6e723144 140002 01"),
        )
        query = Tn4BlockQuery(_THERMOSTAT, 0x14)
        async with _gateway(script) as manager:
            await manager.read_block(3, Tn4BlockQuery(_THERMOSTAT, 0))
            await manager.read_block(3, query)
            async with manager.watch_block_cache() as updates:
                initial = await anext(updates)
                assert isinstance(initial, BlockCacheSnapshot)
                assert len(initial.rows) == 2
                assert any(r.message.decoded.get("units") == 0 for r in initial.rows)
                await manager.read_block(3, query)
                delta = await anext(updates)
                assert (
                    isinstance(delta, CachedBlock)
                    and delta.message.decoded["units"] == 1
                )
            findings = [c async for c in manager.block_cache.changes()]
            assert len(findings) == 1
            assert (findings[0].block_id, findings[0].changes[0].slot) == (0x14, 1)
            assert (await manager.block_cache.stats()).reporting

    async def test_build_reply_matches_the_flash_record(self) -> None:
        assert _IMAGE is not None
        image = await asyncio.to_thread(Path(_IMAGE).read_bytes)
        expected = FirmwareInfo.decode(image[0x1100:0x1134])
        assert FirmwareTarget(expected.target).slug == Path(_IMAGE).stem
        async with _emulated_bridge(()) as bridge:
            assert await bridge.firmware_info() == expected
            await bridge.complete_update(1)
            async with bridge.normal(select_mode=False) as client:
                assert await BridgeManagement(client).firmware_info() == expected
                assert client.clients is not None
                (peer,) = client.clients.snapshot()
                assert peer.local and peer.version

    async def test_shared_subscriptions_survive_other_watchers_leaving(self) -> None:
        async with (
            _emulated_bridge(()) as bridge,
            bridge.normal(select_mode=False) as client,
        ):
            manager = BridgeManagement(client)
            errors = manager.error_reporting
            assert client.shared_gateway
            for port in (1, 3):
                async with (
                    manager.peer_capture([port]),
                    errors.watch([ErrorSource(port)]),
                ):
                    assert (await manager.trace_state()).port_mask & (1 << port)
            assert (await manager.trace_state()).port_mask == 10
            assert await errors.sources() == {ErrorSource.PORT_1, ErrorSource.PORT_3}
            assert not (await manager.stop_trace()).port_mask
            await errors.set_sources([])
            assert not await errors.sources()

    async def test_controller_reopens_endpoint_and_reseeds(self) -> None:
        async with _emulated_endpoint(()) as endpoint:
            controller = TekmarTn4Controller(endpoint, reconnect_interval=0)
            snapshots: asyncio.Queue[AvailableInfo] = asyncio.Queue()
            controller.add_listener(snapshots.put_nowait)
            failures: asyncio.Queue[BaseException] = asyncio.Queue()
            controller.add_error_listener(failures.put_nowait)
            async with controller, asyncio.timeout(5):
                first = await snapshots.get()
                generation = controller.client.session.connection_generation
                await controller.client.transport.close()
                assert isinstance(await failures.get(), ConnectionClosedError)
                assert (await snapshots.get()) is not first
                assert controller.client.session.connection_generation == generation + 1
                assert controller.require_ready_state().data.gateway.reporting_enabled

    async def test_borrowed_controller_stops_on_disconnect(self) -> None:
        async with _gateway_client(()) as client:
            controller = TekmarTn4Controller(client, reconnect_interval=0)
            lost = asyncio.Event()
            controller.add_error_listener(lambda _err: lost.set())
            async with controller, asyncio.timeout(5):
                await client.close()
                await lost.wait()
                assert not controller.is_running
                assert isinstance(controller.last_error, ConnectionClosedError)
                assert client.session.connection_generation == 1

    async def test_raw_echo_is_not_peer_identity(self) -> None:
        body = bytes.fromhex("6e723149 00003f 8e9a01 c60402")
        async with (
            _emulated_bridge([(3, body.hex(), (body.hex(),))]) as bridge,
            bridge.stream() as raw,
        ):
            assert (await raw.send(3, body)).status is TxStatus.ACK
            inventory = NativeInventory()
            echo, peer = await raw.read(), await raw.read()
            assert isinstance(echo, Tn4Frame) and isinstance(peer, Tn4Frame)
            assert echo.body == peer.body == body
            assert echo.rx_flags == RxFlag.LOCAL_ECHO | RxFlag.ACK
            assert inventory.observe(echo) is None and not inventory.devices
            assert peer.rx_flags == 0 and inventory.observe(peer) is not None

    async def test_extended_raw_read_and_return_to_normal(self) -> None:
        script = (_block(3, "23 10000000", "0300", "6e723144 030001 01"),)
        async with _emulated_bridge(script) as bridge:
            async with bridge.stream() as stream:
                batch = await stream.read_block_group(
                    3,
                    Tn4BlockQuery(_THERMOSTAT, 3),
                    source=Tn4Address(0, 0),
                )
                assert (
                    batch.tx_result is not None
                    and batch.tx_result.status is TxStatus.ACK
                )
                frame = batch.require_report()
                assert frame.body.hex() == "6e72314403000101" and frame.rx_flags == 0
            assert set(stream.diagnostics) == set(range(5))
            async with bridge.normal(select_mode=False) as client:
                caps = await BridgeManagement(client).capabilities()
                assert caps is not None and caps.mode is BridgeMode.NORMAL

    async def test_base_raw_native_fanout_has_no_extension_records(self) -> None:
        body = "7fe00001ca"
        script = [(p, body, ()) for p in range(5)]
        async with _emulated_bridge(script) as bridge, bridge.base_stream() as base:
            await base.submit_all(bytes.fromhex(body))
            ports = set()
            for _ in range(5):
                record = await base.read()
                assert isinstance(record, Tn4Frame)
                assert record.body.hex() == body and record.rx_flags is None
                ports.add(record.port)
            assert ports == set(range(5))

    async def test_normal_watch_discovers_io_after_identifying_a_quiet_553(
        self,
    ) -> None:
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        endpoint = IoEndpoint(path.subnet, path.node)
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            _block(3, "23 10000000", "0300", "6e723144 030001 01"),
            _block(3, "23 10000000", "0400", "6e723143 040000"),
            _block(3, "23 10000000", "9700", "6e723143 970000"),
            (
                3,
                "1f600002 2305",
                tuple(
                    f"1f52314d 2305 {ch:02x}06 533100000000 01 0100" for ch in range(6)
                ),
            ),
        )
        complete = asyncio.Event()

        def observe(updated: Tn4Path, state: Tn4State) -> None:
            if (
                updated == path
                and (directory := state.io_directory(path, endpoint))
                and directory.complete
            ):
                assert {c.sample.channel for c in directory.channels} == set(range(6))
                complete.set()

        async with (
            _gateway(script) as manager,
            manager.native_session([path.port]) as capture,
            asyncio.TaskGroup() as tasks,
        ):
            watch = tasks.create_task(
                watch_native(
                    capture,
                    [path],
                    schedules=False,
                    thermostat_targets=False,
                    thermostat_sensors=False,
                    plant_settings=False,
                    setpoint_settings=False,
                    on_change=observe,
                ),
            )
            await complete.wait()
            watch.cancel()

    async def test_normal_watch_reads_known_io_endpoint_from_a_node_zero_peer(
        self,
    ) -> None:
        path = Tn4Path(3, 0x23, 0)
        endpoint = IoEndpoint(0x43, 0xA5)
        script = (
            (
                3,
                "1f600002 43a5",
                (
                    "1f52300d 43a5 0802 473100000000 01 0000",
                    "1f52300d 43a5 f202 503200000000 09 1900",
                ),
            ),
        )
        complete = asyncio.Event()

        def observe(updated: Tn4Path, state: Tn4State) -> None:
            if (
                updated == path
                and (directory := state.io_directory(path, endpoint))
                and directory.complete
            ):
                assert [c.sample.channel for c in directory.channels] == [8, 242]
                complete.set()

        async with (
            _gateway(script) as manager,
            manager.native_session([path.port]) as capture,
            asyncio.TaskGroup() as tasks,
        ):
            watch = tasks.create_task(
                watch_native(
                    capture,
                    [path],
                    io_endpoints={path: (endpoint,)},
                    on_change=observe,
                ),
            )
            async with asyncio.timeout(5):
                await complete.wait()
            watch.cancel()

    async def test_io_recovery_requests_only_the_missing_channel_in_normal_mode(
        self,
    ) -> None:
        script = (
            (
                3,
                "1f600002 2305",
                tuple(
                    f"1f52314d 2305 {ch:02x}06 533100000000 01 0100" for ch in range(5)
                ),
            ),
            (3, "1f400003 230505", ("1f323146 2305 05 00 0000",)),
        )
        async with _gateway(script) as manager:
            read = await read_io_directory(
                manager,
                3,
                IoEndpoint(0x23, 5),
                peer=_THERMOSTAT,
                identity=DeviceIdentity(105102, 1222, 1, 1),
            )
            assert not read.discovery.answered
            assert read.discovery.covered == set(range(5))
            (channel,) = read.supplemental
            assert channel.answered and channel.covered == {5}
            assert read.directory.complete
            assert read.directory.channels[-1].sample.label is None

    async def test_io_recovery_continues_after_a_completed_unanswered_channel(
        self,
    ) -> None:
        script = (
            (
                3,
                "1f600002 2305",
                tuple(
                    f"1f52314d 2305 {ch:02x}06 410042000000 01 0100" for ch in range(4)
                ),
            ),
            (3, "1f400003 230504", ()),
            (3, "1f400003 230505", ("1f323146 2305 05 00 0000",)),
        )
        async with _gateway(script) as manager:
            read = await read_io_directory(
                manager,
                3,
                IoEndpoint(0x23, 5),
                peer=_THERMOSTAT,
                identity=DeviceIdentity(105102, 1222, 1, 1),
            )
            missed, later = read.supplemental
            assert missed.tx_result and missed.tx_result.status is TxStatus.ACK
            assert not missed.answered and not missed.reports
            assert later.answered and later.covered == {5}
            directory = read.directory
            assert not directory.complete
            assert [c.sample.channel for c in directory.channels] == [0, 1, 2, 3, 5]
            assert directory.channels[0].sample.label_text == "AB"
            assert directory.channels[-1].sample.label is None

    async def test_io_discovery_collects_a_reply_train_longer_than_ten_seconds(
        self,
    ) -> None:
        parts = tuple(
            (1850, f"1f52314d 2305 {channel:02x}06 533100000000 01 0100")
            for channel in range(6)
        )
        async with _gateway(((3, "1f600002 2305", parts),)) as manager:
            batch = await manager.read_status(
                3,
                NativeStatusQuery.io(0x23, 5),
                peer=_THERMOSTAT,
            )
            assert batch.answered
            started = batch.reports[0].timestamp_ms
            assert batch.reports[-1].timestamp_ms - started > 10_000
            book = IoDirectory.from_batch(batch)
            assert book.complete
            assert tuple(c.sample.channel for c in book.channels) == tuple(range(6))

    async def test_stage_commands_keep_exact_targets_and_normal_tx_evidence(
        self,
    ) -> None:
        script = (
            (1, "39f00005 abf5018080", ()),
            (4, "3af00005 2300000080", ()),
        )
        purge = StageSelection.from_nodes(0xAB, (1, 16, 24), stage=1, output_level=117)
        override = StageSelection.from_nodes(0x23, (24,), stage=0, output_level=0)
        async with _gateway(script) as manager, manager.trace((1, 4)) as trace:
            first, second = await asyncio.gather(
                manager.send_stage_command(1, StageCommand.START_PURGE, purge),
                manager.send_stage_command(4, StageCommand.END_OVERRIDE_OFF, override),
            )
            assert first is not None and second is not None
            assert (first.port, first.status) == (1, TxStatus.ACK)
            assert (second.port, second.status) == (4, TxStatus.ACK)
            attempts = sorted(
                (tx.frame.port, tx.frame.body)
                for record in trace.drain()
                if isinstance(record, TracePacket)
                and isinstance(tx := record.decoded, TraceTx)
                and tx.origin is TraceOrigin.STAGE_COMMAND
            )
            assert attempts == [(p, bytes.fromhex(body)) for p, body, _ in script]
            target = await manager.traffic.device(Tn4Path(4, 0x23, 24))
            assert target is not None and target.counts.tx_ack == 1
            for node in (1, 16, 24):
                assert await manager.traffic.device(Tn4Path(1, 0xAB, node)) is None
        assert trace.gateway_drops == (0,) * 5 and not trace.host_drops

    async def test_normal_service_frames_preserve_explicit_headers_and_trace(
        self,
    ) -> None:
        script = (
            (0, "687431c1 03", ()),
            (1, "b57431c3 cffe63", ()),
            (2, "b3f431c2 0320", ()),
            (3, "b87431c2 3412", ()),
            (4, "b8f431c3 025634", ()),
        )
        async with _gateway(script) as manager, manager.trace() as trace:
            outcomes = await asyncio.gather(
                *(
                    manager.send_service_frame(
                        p,
                        Tn4Message.from_bytes(bytes.fromhex(body)),
                    )
                    for p, body, _ in script
                ),
            )
            assert all(tx is not None and tx.status is TxStatus.ACK for tx in outcomes)
            attempts = sorted(
                (tx.frame.port, tx.frame.body)
                for record in trace.drain()
                if isinstance(record, TracePacket)
                and isinstance(tx := record.decoded, TraceTx)
                and tx.origin is TraceOrigin.SERVICE_FRAME
            )
            assert attempts == [(p, bytes.fromhex(body)) for p, body, _ in script]
        assert trace.gateway_drops == (0,) * 5 and not trace.host_drops

    async def test_link_timing_reads_from_the_production_image(self) -> None:
        async with _gateway(()) as manager:
            caps = await manager.capabilities()
            assert caps is not None and caps.features & BridgeFeature.LINK_TIMING
            service = await manager.link_service_timing()
            assert service.max_pass_us >= service.max_receive_us > 0
            assert service.max_line_us > 0
            for port in range(caps.ports):
                sample = await manager.port_transmit_timing(port)
                assert sample.port == port
                assert sample.max_poll_gap_us > 0  # Cold-start discovery.
                assert sample.last_miss is None

    async def test_watch_reads_cataloged_thermostat_input_samples(self) -> None:
        script = tuple(
            _block(3, "23 10000000", block, report)
            for block, report in (
                ("0000", "6e723149 00003f c1a201 d20405"),  # 532
                ("0300", "6e723146 030007 010409"),
                ("0d00", "6e723145 0d0003 0102"),
                ("1500", "6e723149 15003f 0006 e405 1006"),
                ("1700", "6e72314a 17007f 02 f505 e405 0806"),
                ("1800", "6e723143 180000"),
            )
        )
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        complete = asyncio.Event()

        def observe(updated: Tn4Path, state: Tn4State) -> None:
            assert updated == path
            climate = state.climate(path)
            if climate is not None and not state.missing_sensor_reads(path):
                room = climate.sensors.room
                assert room is not None and room.average_raw == 0x600
                assert climate.sensors.average_floor_f == 67.5
                assert climate.sensors.inputs[-1].current_raw is None
                complete.set()

        async with (
            _gateway(script) as manager,
            manager.native_session([3]) as capture,
            asyncio.TaskGroup() as tasks,
        ):
            watch = tasks.create_task(
                watch_native(
                    capture,
                    [path],
                    thermostat_targets=False,
                    schedules=False,
                    on_change=observe,
                ),
            )
            await complete.wait()
            watch.cancel()

    async def test_sensor_readback_and_zero_mask_through_normal_firmware(self) -> None:
        script = tuple(
            _block(3, "23 10000000", block, report)
            for block, report in (
                ("0000", "6e723149 00003f c1a201 d20405"),
                ("0d00", "6e723145 0d0003 0102"),
                ("1500", "6e723145 150003 0006"),
                ("1700", "6e723146 170007 02f505"),
                ("1800", "6e723143 180000"),
                ("1700", "6e723143 170000"),
            )
        )
        async with _gateway(script) as manager:
            result = await read_thermostat_sensors(manager, 3, _THERMOSTAT)
            assert not result.unanswered_blocks
            monitor = ThermostatSensorMonitor.from_batches(result.batches)
            assert monitor.devices == (result.device,)
            inputs = {item.slot: item for item in monitor.devices[0].sensors.inputs}
            assert inputs[SensorSlot.EXTERNAL_1].current_raw == 0x05F5
            replacement = await manager.read_block_group(
                3,
                Tn4BlockQuery(_THERMOSTAT, 0x17),
            )
            assert monitor.observe(replacement.require_report())
            inputs = {item.slot: item for item in monitor.devices[0].sensors.inputs}
            assert inputs[SensorSlot.EXTERNAL_1].current_raw is None
            snapshot = NativeSnapshot((*result.batches, replacement), ())
            (read_sensors,) = snapshot.thermostat_sensors
            (read_climate,) = snapshot.thermostats
            assert (
                read_sensors.sensors
                == read_climate.sensors
                == monitor.devices[0].sensors
            )

    async def test_thermostat_equipment_blocks_through_normal_firmware(self) -> None:
        script = tuple(
            _block(3, "23 10000000", block, report)
            for block, report in (
                ("0000", "6e723149 00003f 8e9a01 c60403"),
                ("0100", "6e723148 01001f 02 8b 00 0d cb"),
                ("0400", "6e723149 040031 02 aabbcc 01 03"),
                ("0800", "6e723147 080017 04 00 23 07"),
                ("5800", "6e723144 580001 01"),
            )
        )
        async with _gateway(script) as manager:
            batches = [
                await manager.read_block_group(3, Tn4BlockQuery(_THERMOSTAT, b))
                for b in (0, 1, 4, 8, 0x58)
            ]
            assert all(not batch.missing_nodes for batch in batches)
            (thermostat,) = NativeSnapshot(tuple(batches), ()).thermostats
            setup = thermostat.setup
            assert setup.product.model == "553"
            assert setup.stage_setup and setup.stage_setup.heating_stage1.pump_required
            assert setup.floor_cooling_enabled is True
            assert (
                setup.cooling_setup and setup.cooling_setup.minimum_off_time_raw is None
            )
            fan = thermostat.adjustments.fan_setup
            assert fan and fan.delay_raw == 7 and fan.purge_raw is None

    async def test_thermostat_monitor_blocks_through_normal_firmware(self) -> None:
        script = tuple(
            _block(3, "23 10000000", block, report)
            for block, report in (
                ("0000", "6e723149 00003f 8e9a01 c60403"),
                ("0a00", "6e723146 0a000d 81 3412"),
                ("1b00", "6e723147 1b0017 01000002"),
                ("9900", "6e723145 990003 7856"),
                ("9a00", "6e723145 9a0003 0000"),
                ("a800", "6e723144 a80001 00"),
            )
        )
        async with _gateway(script) as manager:
            batches = [
                await manager.read_block_group(3, Tn4BlockQuery(_THERMOSTAT, b))
                for b in (0, 0x0A, 0x1B, 0x99, 0x9A, 0xA8)
            ]
            assert all(not batch.missing_nodes for batch in batches)
            (thermostat,) = NativeSnapshot(tuple(batches), ()).thermostats
            assert thermostat.adjustments.onboard_humidity_enabled is False
            assert thermostat.adjustments.humidity is None
            equipment = thermostat.equipment
            assert (
                equipment.filter_usage
                and equipment.filter_usage.value.interval_raw is None
            )
            assert equipment.filter_usage.value.elapsed_raw == 0x1234
            assert equipment.relay_status and equipment.relay_status.value.fan1 == 2
            assert equipment.relay_status.value.fan2 is None
            assert [(r.block.value, r.hours) for r in equipment.runtimes] == [
                (0x99, 0x5678),
                (0x9A, 0),
            ]

    async def test_554_minimum_heat_report_through_normal_firmware(self) -> None:
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8d9a01 d80403"),
            _block(3, "23 10000000", "5200", "6e723145 520009 28 25"),
        )
        async with _gateway(script) as manager:
            batches = [
                await manager.read_block_group(3, Tn4BlockQuery(_THERMOSTAT, b))
                for b in (0, RoomLimit.MINIMUM_ROOM_HEAT)
            ]
            assert batches[1].require_report().message.payload == bytes.fromhex(
                "5200 09 28 25",
            )
            (thermostat,) = NativeSnapshot(tuple(batches), ()).thermostats
            assert thermostat.setup.product.model == "554"
            (limit,) = thermostat.adjustments.limits
            assert limit.limit is RoomLimit.MINIMUM_ROOM_HEAT
            assert limit.slots == (40, None, None, 37, None)

    async def test_operating_policy_blocks_through_normal_firmware(self) -> None:
        script = tuple(
            _block(3, "23 10000000", block, report)
            for block, report in (
                ("0000", "6e723149 00003f 8e9a01 c60403"),
                ("0b00", "6e723149 0b0013 02 4a aabb 39 cc"),
                ("0c00", "6e723144 0c0001 20"),
                ("a900", "6e723145 a90009 00ff"),
                ("aa00", "6e723144 aa0001 fe"),
                ("ad00", "6e723144 ad0001 05"),
            )
        )
        async with _gateway(script) as manager:
            batches = [
                await manager.read_block_group(3, Tn4BlockQuery(_THERMOSTAT, b))
                for b in (0, 0x0B, 0x0C, 0xA9, 0xAA, 0xAD)
            ]
            assert all(not batch.missing_nodes for batch in batches)
            ((path, policy),) = NativeSnapshot(tuple(batches), ()).operating_policies
            assert path == Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
            assert policy.shutdown_source_raw == 2
            assert policy.warm_shutdown and policy.warm_shutdown.slots == (
                74,
                None,
                None,
                57,
                None,
            )
            assert (
                policy.cold_shutdown and policy.cold_shutdown.raw(TargetSlot.WAKE) == 32
            )
            assert (
                policy.balance_point and policy.balance_point.raw(TargetSlot.WAKE) == 0
            )
            assert policy.balance_point.raw(TargetSlot.SLEEP) == 255
            assert policy.balance_point_schedule_raw == 254
            assert policy.compressor_during_backup_raw == 5

    async def test_watch_resumes_busy_wire_after_an_abandoned_firmware_read(
        self,
    ) -> None:
        blocked = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        healthy = Tn4Path(4, _PLANT.subnet, _PLANT.node)
        script = (
            (3, "6d70000b 4100 23 10000000 00000000", ()),
            _block(3, "23 10000000", "0000", "6e723149 00003f 430d03 c60402"),
            _block(4, "2a 80000000", "0000", "6e72a209 00003f 440d03 b60402"),
        )
        evidence: list[Tn4Path] = []
        admitted = asyncio.Event()
        complete = asyncio.Event()
        rejections = 0

        def on_packet(packet: Packet, outbound: bool, _literal: bool) -> None:  # noqa: FBT001
            nonlocal rejections
            if outbound or packet.type != 6:
                return
            if packet.data.startswith(bytes.fromhex("040ff04b54 03")):
                admitted.set()
            elif packet.data.startswith(bytes.fromhex("0406f04b54 0ff04b54 01 03")):
                rejections += 1

        def observe(path: Tn4Path, state: Tn4State) -> None:
            if path not in evidence and state.identity(path) is not None:
                evidence.append(path)
                if len(evidence) == 2:
                    complete.set()

        with observe_bridge_packets(on_packet):
            async with (
                _gateway(script) as manager,
                manager.native_session([3, 4]) as capture,
                asyncio.TaskGroup() as tasks,
            ):
                read = tasks.create_task(
                    manager.read_block(3, Tn4BlockQuery(_THERMOSTAT, 0x41)),
                )
                await admitted.wait()
                read.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await read
                watch = tasks.create_task(
                    watch_native(capture, [blocked, healthy], on_change=observe),
                )
                await complete.wait()
                assert evidence == [healthy, blocked] and rejections == 1
                watch.cancel()

    async def test_passive_watch_publishes_unsolicited_mode_without_querying_it(
        self,
    ) -> None:
        request = "6d70000b 0000 23 10000000 00000000"
        identity = "6e723149 00003f 8e9a01 c60402"
        script = (
            (3, request, (identity,)),
            (
                3,
                request,
                (
                    "6e723146 030007 000409",
                    "6e723146 030007 010409",
                    identity,
                ),
            ),
        )
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        modes: list[ThermostatMode] = []
        changed = asyncio.Event()

        def observe(updated: Tn4Path, state: Tn4State) -> None:
            assert updated == path
            if (climate := state.climate(path)) and climate.setup.mode is not None:
                modes.append(climate.setup.mode)
                if climate.setup.mode is ThermostatMode.HEAT:
                    changed.set()

        async with (
            _gateway(script) as manager,
            manager.native_session([3]) as capture,
            asyncio.TaskGroup() as tasks,
        ):
            watch = tasks.create_task(
                watch_native(capture, source=None, on_change=observe),
            )
            # A second identity exchange lets the peer publish its mode changes
            # before replying, without competing with autonomous discovery.
            await manager.read_block(3, Tn4BlockQuery(_THERMOSTAT, 0))
            await manager.read_block(3, Tn4BlockQuery(_THERMOSTAT, 0))
            async with asyncio.timeout(5):
                await changed.wait()
            assert modes == [ThermostatMode.OFF, ThermostatMode.HEAT]
            watch.cancel()

    async def test_air_group_announcement_refreshes_setup_via_firmware(self) -> None:
        info = "6e723149 00003f 8e9a01 c60402"
        script = (
            _block(3, "23 10000000", "0000", info),
            _block(3, "23 10000000", "0300", "6e723146 030007 010403"),
            (
                3,
                "6d70000b 0000 23 10000000 00000000",
                ("76a23142 8583", "76a23142 e5a3", info),
            ),
            (3, "6d700007 0300 23 10000000", ("6e723146 030007 010405",)),
        )
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        observations: list[tuple[int | None, tuple[int, bool]]] = []
        reserved: list[tuple[object, object]] = []
        confirmed = asyncio.Event()

        def observe(updated: Tn4Path, state: Tn4State) -> None:
            if (
                updated == path
                and (device := state.climate(path))
                and (role := device.air_group_configuration)
            ):
                group = device.setup.air_group_id
                observations.append((group, role.role))
                fields = role.fields()
                reserved.append((fields["reserved0"], fields["reserved1"]))
                if group == 5:
                    confirmed.set()

        async with (
            _gateway(script) as manager,
            manager.native_session([3]) as capture,
            asyncio.TaskGroup() as tasks,
        ):
            watch = tasks.create_task(
                watch_native(capture, source=None, on_change=observe),
            )
            identify = Tn4BlockQuery(_THERMOSTAT, 0)
            await manager.read_block(3, identify)
            await manager.read_block(3, Tn4BlockQuery(_THERMOSTAT, 3))
            await manager.read_block(3, identify)
            async with asyncio.timeout(5):
                await confirmed.wait()
            assert observations[0] == (3, (5, True))
            assert observations[-1] == (5, (5, True))
            assert (1, 1) in reserved
            watch.cancel()

    async def test_member_channels_do_not_repoll_mode_via_firmware(self) -> None:
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        outdoor = "72f23002 0106"
        setup_read = "6d700007 0300 23 10000000"
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            (
                3,
                "32700000",
                ("76f23148 01032a0006000000", "76f23148 2105500106000000", outdoor),
            ),
            (3, setup_read, ("6e723146 030007 020401",)),
            (3, "6d700007 1400 23 10000000", ("6e723144 140002 00",)),
            (
                3,
                "32700000",
                ("76f23148 01032a0206000000", "76f23148 2105500306000000", outdoor),
            ),
            (3, "32700000", ("76f23148 2104500306000000", outdoor)),
            (3, setup_read, ("6e723146 030007 010401",)),
        )
        state = Tn4State()

        async def wait_mode(
            capture: NormalPeerCapture,
            mode: ThermostatMode,
        ) -> None:
            async with asyncio.timeout(5):
                while (
                    climate := state.climate(path)
                ) is None or climate.setup.mode != mode:
                    state.observe(await capture.read())

        async with _gateway(script) as manager, manager.peer_capture([3]) as capture:
            await manager.read_block(3, Tn4BlockQuery(path.address, 0))
            query = NativeStatusQuery(StatusRequest.OUTDOOR)
            assert (await manager.read_status(3, query)).answered
            await wait_mode(capture, ThermostatMode.AUTO)

            assert (await manager.read_status(3, query)).answered
            async with asyncio.timeout(5):
                while True:
                    state.observe(await capture.read())
                    channels = state.air_channels(path)
                    if (
                        channels
                        and channels.cool
                        and channels.cool.reading.temperature_raw == 0x0603
                    ):
                        assert channels.heat and channels.heat.reading.calling
                        assert not channels.cool.reading.calling
                        assert channels.heat.reading.temperature_raw == 0x0602
                        break

            assert (await manager.read_status(3, query)).answered
            await wait_mode(capture, ThermostatMode.HEAT)

    async def test_invalid_block_layout_is_trace_only_on_the_firmware(self) -> None:
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        bad = "6e723184 000007aa"  # Node six, only one of three identity bytes.
        setup = "6e723146 030007 010401"
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            (
                3,
                "6d70000b 0300 23 10000000 00000000",
                ("6e723144 030007ff", setup),
            ),
            (
                3,
                "32700000",
                (bad, "6e723144 260000e7", "6e723144 2c001012", "72f23002 0106"),
            ),
        )
        async with _gateway_client(script) as client:
            manager = BridgeManagement(client)
            async with manager.peer_capture((3,)) as capture:
                await manager.read_block(3, Tn4BlockQuery(path.address, 0))
                report = await manager.read_block(3, Tn4BlockQuery(path.address, 3))
                assert report.body == bytes.fromhex(setup)
                query = NativeStatusQuery(StatusRequest.OUTDOOR)
                assert (await manager.read_status(3, query)).answered
                address = path.address.tha_address(path.port)
                assert address is not None
                assert await client.get_inventory_addresses() == (address,)
                mode = await client.request_response(
                    TrpcMethod.MODE_SETTING,
                    fields=AddressFields(address),
                )
                assert mode and mode.require("mode") == ThermostatMode.HEAT

                bad_body = bytes.fromhex(bad)
                async with asyncio.timeout(5):
                    while True:
                        frame = await capture.read()
                        if isinstance(frame, Tn4Frame) and frame.body == bad_body:
                            assert "truncated" in frame.decoded
                            break

    async def test_local_override_and_unavailable_mask_through_normal_firmware(
        self,
    ) -> None:
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 078701 8a0401"),
            _block(3, "23 10000000", "3700", "6e723144 370001 07"),
            _block(3, "23 10000000", "3700", "6e723143 370000"),
        )
        path = Tn4Path(3, _THERMOSTAT.subnet, _THERMOSTAT.node)
        async with _gateway(script) as manager:
            identity = await manager.read_block_group(
                3,
                Tn4BlockQuery(_THERMOSTAT, 0),
            )
            query = Tn4BlockQuery(_THERMOSTAT, 0x37)
            override = await manager.read_block_group(3, query)
            missing = await manager.read_block_group(3, query)
            assert not override.missing_nodes and not missing.missing_nodes
            state = NativeSnapshot((identity, override), ()).observed_state()
            calendar = state.schedule(path)
            assert calendar is not None and calendar.local_override is not None
            assert calendar.local_override.mode is LocalScheduleOverride.AUTO_4
            assert not calendar.schedules and not calendar.signals
            assert state.observe(missing.require_report()) == (path,)
            updated = state.schedule(path)
            assert updated is not None and updated.local_override is None

    async def test_humidity_status_through_normal_firmware(self) -> None:
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60403"),
            (
                3,
                "32200005 2310000000",
                ("32323147 02812c34125518", "3232314b 02812c34125518262d39ca"),
            ),
        )
        async with _gateway(script) as manager:
            identity = await manager.read_block_group(
                3,
                Tn4BlockQuery(_THERMOSTAT, 0),
            )
            batch = await manager.read_status(
                3,
                NativeStatusQuery.humidity(0x23, 0x10),
                peer=_THERMOSTAT,
            )
            assert batch.answered
            (report,) = batch.reports
            assert report.message.payload == bytes.fromhex("02812c34125518262d39ca")
            assert report.decoded["extension_hex"] == "ca"
            (thermostat,) = NativeSnapshot((identity,), (batch,)).thermostats
            sample = thermostat.adjustments.humidity
            assert sample is not None and sample.frame is report
            assert sample.value.relative_percent == 44
            assert sample.value.sensor_bytes == bytes.fromhex("1826")
            assert sample.value.humidify_target_raw == 45
            assert sample.value.dehumidify_target_raw == 57

    async def test_dual_selector_humidity_read(self) -> None:
        # Seed identity so a newly observed thermostat does not start a
        # background block-zero probe while the host closes the UART.
        script = (
            _block(3, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            (3, "32200009 23 00000800 20000000", ("32323146 00002b341255",)),
        )
        async with _gateway(script) as manager:
            await manager.read_block(3, Tn4BlockQuery(_THERMOSTAT, 0))
            direct = await manager.read_status(
                3,
                NativeStatusQuery.humidity_for_node(
                    _THERMOSTAT.subnet,
                    _THERMOSTAT.node,
                ),
                peer=_THERMOSTAT,
            )
            assert direct.answered and direct.reports[0].decoded["control"] == 43

    async def test_thermostat_mode_target_and_weekend_schedule(self) -> None:
        def read(block: str, reply: str) -> Exchange:
            return _block(3, "23 10000000", block, reply)

        identify = read("0000", "6e723149 00003f 8e9a01 c60402")
        displayed_mode = "6e723146 030007 000409"
        off = read("0300", displayed_mode)
        heat = read("0300", "6e723146 030007 010409")
        displayed_target = "6e723148 05001f 2a212a211e"
        target = read("0500", displayed_target)
        retained = "6e723148 05001f 2d212a211e"
        cycle = read("0f00", "6e723146 0f000d 010101")
        weekend = read("1300", "6e72314a 13007f 0306090c0f1215")
        script = (
            identify,
            off,
            off,
            (3, "6df00007 2305 0300 010409", ()),
            # Firmware independently refreshes the legacy ModeSetting cache.
            (3, "6d700007 0300 23 10000000", heat[2]),
            heat,
            identify,
            target,
            target,
            (3, "6df00009 2305 0500 2e212a211e", ()),
            # The thermostat retained a different value despite ACKing the write.
            read("0500", retained),
            identify,
            cycle,
            weekend,
            weekend,
            (3, "6df0000b 2305 1300 0306090c0f3030", ()),
            read("1300", "6e723145 130060 3030"),  # Compact Sat/Sun readback.
            identify,
            cycle,
            read("1000", "6e72314a 10007f 2a2a2a2a2a3636"),
            read("1300", "6e72314a 13007f 0306090c0f3030"),
        )
        async with _gateway(script) as manager:
            expected = DeviceIdentity(105102, 1222, 2, None)
            mode = await manager.write_thermostat_mode(
                3,
                _THERMOSTAT,
                ThermostatMode.HEAT,
                expected_identity=expected,
                expected_report=Tn4Frame(3, 42, bytes.fromhex(displayed_mode)),
                preview=False,
            )
            assert mode.status is NativeWriteStatus.CONFIRMED
            assert mode.readback is not None
            assert mode.readback.require_report().decoded["mode_setting"] == 1
            value = await manager.write_thermostat_target(
                3,
                _THERMOSTAT,
                ThermostatTargetChange(ThermostatTarget.HEAT, TargetSlot.WAKE, 23),
                expected_identity=expected,
                expected_report=Tn4Frame(3, 42, bytes.fromhex(displayed_target)),
                preview=False,
            )
            assert value.tx_result and value.tx_result.status is TxStatus.ACK
            assert value.status is NativeWriteStatus.DIFFERENT
            assert value.readback is not None
            assert value.readback.require_report().body == bytes.fromhex(retained)
            row = await manager.write_schedule_time(
                3,
                ScheduleTarget(_THERMOSTAT),
                ScheduleChange(ScheduleEvent.UNOCCUPIED, Day.SUNDAY, time(8)),
                expected_identity=expected,
                preview=False,
            )
            assert row.status is NativeWriteStatus.CONFIRMED
            week = await read_weekly_schedule(
                manager,
                3,
                ScheduleTarget(_THERMOSTAT),
                source=Tn4Address(0, 0),
            )
            assert week.table_complete
            occupied, unoccupied = week.rows
            assert occupied.display_event is ScheduleEvent.OCCUPIED
            assert unoccupied.display_event is ScheduleEvent.UNOCCUPIED
            assert unoccupied.days == (3, 6, 9, 12, 15, 48, 48)

    async def test_scene_and_clock_broadcasts_and_verified_response_edit(self) -> None:
        port = 3
        before = _block(port, "23 10000000", "0e00", "6e72314b 0e00ff 000a050304030001")
        script = (
            (3, "2ff00003 05b400", ()),
            (1, "31f00005 1e01060e1e", ()),
            _block(port, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            before,
            before,
            (port, "6df0000c 2305 0e00 000a050504030000", ()),
            _block(port, "23 10000000", "0e00", "6e723145 0e0088 0500"),
        )
        async with _gateway(script) as manager:
            (scene,) = await LineBroadcast.scene(
                (3,),
                NativeScene.TEMPORARY_OCCUPIED,
            ).send(manager)
            (clock,) = await LineBroadcast.clock(
                (1,),
                datetime(2030, 7, 15, 0, 30, tzinfo=UTC),
            ).send(manager)
            assert scene.port == 3 and scene.link_acknowledged
            assert clock.port == 1 and clock.link_acknowledged
            changes = scene_response_fields(
                NativeScene.PERMANENT_4,
                SceneResponse.SCHEDULE,
            ) | {
                NativeField.SCENES_ENABLED: 0,
            }
            result = await manager.write_block(
                port,
                Tn4BlockQuery(_THERMOSTAT, WritableBlock.SCENE_SETUP),
                changes,
                expected_identity=DeviceIdentity(105102, 1222, 2, None),
                preview=False,
            )
            assert (
                result.status is NativeWriteStatus.CONFIRMED
                and result.readback is not None
            )
            verified = SceneSetup(result.readback.require_report())
            assert verified.enabled is False
            assert (
                verified.configured_response(NativeScene.PERMANENT_4)
                is SceneResponse.SCHEDULE
            )

    async def test_thermostat_mode_rejects_a_replaced_peer(self) -> None:
        port = 3
        expected = DeviceIdentity(105102, 1222, 2, None)  # Selected 553.
        response = "6e723149 00003f c1a201 d20402"  # A 532 now claims the same node.
        query = _block(port, "23 10000000", "0000", response)
        # The next admissible transmission is a new read, never a setup or update.
        async with _gateway((query, query)) as manager:
            with self.assertRaises(DeviceIdentityMismatchError) as raised:
                await manager.write_thermostat_mode(
                    port,
                    _THERMOSTAT,
                    ThermostatMode.HEAT,
                    expected_identity=expected,
                    preview=False,
                )
            assert raised.exception.expected == expected
            assert raised.exception.observed == DeviceIdentity(107201, 1234, 2, None)
            reply = await manager.read_block(port, Tn4BlockQuery(_THERMOSTAT, 0))
            assert reply.body == bytes.fromhex(response)

    async def test_peer_address_move_aborts_an_admitted_edit(self) -> None:
        port = 3
        initial = _block(port, "23 10000000", "0500", "6e723148 05001f 2a212a211e")
        guard: Exchange = (port, initial[1], ("7e736182 2305",))
        # A subsequent read of the new address can use the released port.
        moved = Tn4Address(0x36, 6)
        script = (
            _block(port, "23 10000000", "0000", "6e723149 00003f 8e9a01 c60402"),
            initial,
            guard,
            _block(port, "36 20000000", "0000", "6e736189 00003f 8e9a01 c60402"),
        )
        async with _gateway(script) as manager:
            result = await manager.write_block(
                port,
                Tn4BlockQuery(_THERMOSTAT, 5),
                {NativeField.WAKE: 46},
                expected_identity=DeviceIdentity(105102, 1222, 2, None),
                preview=False,
            )
            assert result.status is NativeWriteStatus.TARGET_MOVED
            assert result.guard_result and result.guard_result.completed_frame
            assert result.tx_result is None and result.readback is None
            report = await manager.read_block(port, Tn4BlockQuery(moved, 0))
            assert report.message.source == moved

    async def test_schedule_setup_stages_a_row_then_enables_a_553(self) -> None:
        def read(block: str, answer: str) -> Exchange:
            return _block(3, "23 10000000", block, answer)

        identify = read("0000", "6e723149 00003f 8e9a01 c60402")
        setup = read("0f00", "6e723148 0f001d 00ed030100")
        wake = read("1000", "6e72314a 10007f 0306090c0f1215")
        sleep = read("1300", "6e72314a 13007f 30303030303030")
        script = (
            identify,
            setup,
            identify,
            setup,
            wake,
            sleep,
            identify,
            setup,
            wake,
            wake,
            (3, "6df0000b 2305 1000 2d06090c0f1215", ()),
            read("1000", "6e723144 100001 2d"),
            setup,
            setup,
            (3, "6df0000a 2305 0f00 01ed03010000", ()),
            read("0f00", "6e723148 0f001d 01ed030100"),
        )
        async with _gateway(script) as manager:
            target = ScheduleTarget(_THERMOSTAT)
            before = await read_weekly_schedule(
                manager,
                3,
                target,
                source=Tn4Address(0, 0),
            )
            result = await manager.configure_schedule(
                3,
                target,
                ScheduleSetupChange(
                    binding=ScheduleBinding.ZONE,
                    times=(
                        ScheduleChange(ScheduleEvent.OCCUPIED, Day.MONDAY, time(7, 30)),
                    ),
                ),
                expected_config=before.config,
                expected_identity=DeviceIdentity(105102, 1222, 2, None),
                preview=False,
            )
            assert not result.remaining and result.status is NativeWriteStatus.CONFIRMED
            assert all(
                s.guard_result and s.guard_result.completed_frame for s in result.steps
            )
            assert [s.proposed.payload[2:4].hex() for s in result.steps] == [
                "1000",
                "0f00",
            ]

    async def test_timer_format_preserves_index_and_master_in_all_four_rows(
        self,
    ) -> None:
        timer = Tn4Address(0x45, 5)
        identity = _block(3, "45 10000000", "0000", "6e745149 00003f ef8a01 950402")

        def row(block: str, header: str) -> Exchange:
            return _block(
                3,
                "45 10000000",
                block,
                f"6e74514b {block}ff {header} 2a2a2a2a2a2a2a",
                "02",
            )

        wake = row("3800", "7a")
        script = [
            identity,
            wake,
            *(row(b, "7a") for b in ("3900", "3a00", "3b00")),
            identity,
            wake,
        ]
        for b in ("3900", "3a00", "3b00", "3800"):
            before = row(b, "7a")
            script.extend(
                (
                    before,
                    before,
                    (3, f"6df0000c 4505 {b} 5a2a2a2a2a2a2a2a", ()),
                    row(b, "5a"),
                ),
            )
        async with _gateway(script) as manager:
            result = await manager.configure_schedule(
                3,
                ScheduleTarget(timer, system=3),
                ScheduleSetupChange(cycle=ScheduleCycle.FIVE_TWO),
                expected_binding=ScheduleBinding.MASTER_3,
                preview=False,
            )
            assert result.status is NativeWriteStatus.CONFIRMED and not result.remaining
            assert len(result.steps) == 4
            assert all(s.proposed.payload[4] == 0x5A for s in result.steps)

    async def test_indexed_timer_edit_uses_its_resolved_owner(self) -> None:
        local = Tn4Path(3, 0x45, 5)
        mirror = Tn4Path(2, local.subnet, local.node)
        ports = (local.port, mirror.port)
        identify = "6e745149 00003f ef8a01 950402"  # 033 timer.
        past = "6e74514b 3800ff 7a 0106090c0f1215"
        before = "6e74514b 3800ff 7a 0306090c0f1215"
        readback = "6e745145 380003 7a 30"

        def read(port: int, block: str, answer: str, selector: str = "00") -> Exchange:
            return _block(port, "45 10000000", block, answer, selector)

        script = (
            (3, "3f700000", ("7ff457c0",)),
            (2, "3f700000", ("7ff677c0",)),
            read(2, "0000", identify),
            read(2, "3800", past, "02"),
            read(3, "0000", identify),
            read(3, "3800", before, "02"),
            read(3, "0000", identify),
            read(3, "3800", before, "02"),
            read(3, "3800", before, "02"),
            (3, "6df0000c 4505 3800 7a 3006090c0f1215", ()),
            read(3, "3800", readback, "02"),
        )
        state = Tn4State()
        async with _gateway(script) as manager, manager.peer_capture(ports) as capture:
            for port in ports:
                present = await manager.read_status(
                    port,
                    NativeStatusQuery(StatusRequest.MASTER),
                )
                assert present.answered
            query = Tn4BlockQuery(local.address, 0x38, selector=2)
            for path in (mirror, local):
                await manager.read_block(path.port, Tn4BlockQuery(path.address, 0))
                await manager.read_block(path.port, query)
            async with asyncio.timeout(5):
                while any(state.block(p, 0x38, 2) is None for p in (local, mirror)):
                    state.observe(await capture.read())
            owner = state.system_schedule(3, ports=ports).owner
            assert owner and owner.config.setup.body == bytes.fromhex(before)
            assert owner.config.setup.port == local.port
            expected = state.identity(local)
            assert expected is not None
            result = await manager.write_schedule_time(
                owner.config.setup.port,
                owner.config.target,
                ScheduleChange(ScheduleEvent.OCCUPIED, Day.MONDAY, time(8)),
                expected_identity=expected,
                preview=False,
            )
            assert result.status is NativeWriteStatus.CONFIRMED
            assert result.readback
            assert result.readback.require_report().body == bytes.fromhex(readback)

    async def test_snowmelt_uses_configured_zone_and_separate_group(self) -> None:
        def read(block: str, reply: str) -> Exchange:
            return _block(2, "14 04000000", block, reply)

        app = read("d000", "6e7140c5 d00003 0302")
        zone = read("c000", "6e7140c4 c00001 03")
        script = (
            read("0000", "6e7140c9 00003f 499d01 ca0402"),
            app,
            zone,
            (2, "17f00004 11022526", ("57e140c8 1902250400260600",)),
            (2, "21f00002 0401", ()),
            (2, "17f00003 11011b", ("57e140c5 19011b0304",)),
            app,
            zone,
            (
                2,
                "17f00004 11021922",
                ("57e140c5 210122ff05", "57e140c5 1901190200", "57e140c5 1901220006"),
            ),
        )
        async with _gateway(script) as manager:
            result = await manager.set_snowmelt_group(
                2,
                _SNOW,
                SnowmeltOperation.MELT,
                enabled=True,
                expected_group=4,
                expected_zone=3,
                preview=False,
            )
            assert (result.group, result.zone) == (4, 3)
            assert result.status is SnowmeltGroupStatus.STATE_REPORTED
            assert result.observed_state is SnowmeltOperatingState.MELTING
            reading = await manager.read_snowmelt_status(2, _SNOW, keys=b"\x19\x22")
            assert reading.answered and len(reading.reports) == 2
            assert all(report.message.source == _SNOW for report in reading.reports)
            water = reading.snowmelt_pair(SnowmeltKey.WATER_DETECTION)
            slab = reading.snowmelt_pair(SnowmeltKey.SLAB_TEMPERATURE)
            assert water and water.water_detection is WaterDetection.DRY
            assert slab and slab.raw == 0x600

    async def test_snowmelt_idle_target_off_does_not_enable_a_group(self) -> None:
        def read(block: str, reply: str) -> Exchange:
            return _block(2, "14 04000000", block, reply)

        baseline = read("7200", "6e7140c5 720003 b004")
        script = (
            read("0000", "6e7140c9 00003f 499d01 ca0402"),
            read("d000", "6e7140c5 d00003 0302"),
            baseline,
            baseline,
            (2, "6df00006 1403 7200 0000", ()),
            read("7200", "6e7140c5 720003 0000"),
        )
        async with _gateway(script) as manager:
            result = await manager.write_snowmelt_setpoint(
                2,
                _SNOW,
                SnowmeltBlock.IDLE_SETPOINT,
                None,
                expected_application=SnowmeltApplication.ELECTRIC,
                preview=False,
            )
            assert result.status is NativeWriteStatus.CONFIRMED
            assert result.readback is not None
            assert result.readback.require_report().decoded["idle_setpoint_raw"] == 0

    async def test_qualified_settings_guard_and_preserve_complete_images(self) -> None:
        def read(block: str, reply: str) -> Exchange:
            return _block(2, "14 04000000", block, reply)

        who = DeviceIdentity(105801, 1226, 2, None)
        identity = read("0000", "6e7140c9 00003f 499d01 ca0402")
        app = "6e7140c5 d00003 0302"
        timer = "6e7140c5 750003 0101"
        units = "6e7140c9 140002 f000cafeabad"
        binding = "6e7140c9 0f0021 00aabbccddef"
        minutes = read("7500", timer)
        prefs = read("1400", units)
        schedule = read("0f00", binding)
        script = (
            identity,
            read("d000", app),
            minutes,  # The operator's initial view.
            read("d000", app),
            identity,
            minutes,
            identity,
            minutes,  # Firmware verifies model and block independently.
            (2, "6df00006 1403 7500 6801", ()),
            read("7500", "6e7140c5 750003 6801"),
            identity,
            prefs,
            identity,
            prefs,
            (2, "6df0000a 1403 1400 f001cafeabad", ()),
            read("1400", "6e7140c4 140002 01"),
            identity,
            schedule,
            schedule,
            (2, "6df0000a 1403 0f00 01aabbccddef", ()),
            read("0f00", "6e7140c9 0f0021 01aabbccddef"),
        )
        async with _gateway(script) as manager:
            identified = await manager.read_block(2, Tn4BlockQuery(_SNOW, 0))
            assert DeviceIdentity.from_report(identified.message.identity_block) == who
            application = await manager.read_block(2, Tn4BlockQuery(_SNOW, 0xD0))
            report = await manager.read_block(2, Tn4BlockQuery(_SNOW, 0x75))
            setting = SnowmeltTimerSetting.from_reports(
                SnowmeltBlock.ADDITIONAL_MELT_TIME,
                report,
                who,
                {(0xD0, None): application},
            )
            assert setting is not None
            result = await manager.write_snowmelt_timer(setting, 360, preview=False)
            assert result.status is NativeWriteStatus.CONFIRMED
            for b, field, expected in (
                (0x14, NativeField.TEMPERATURE_UNITS, units),
                (0x0F, NativeField.HEATING_SCHEDULE_ID, binding),
            ):
                result = await manager.write_block(
                    2,
                    Tn4BlockQuery(_SNOW, b),
                    {field: 1},
                    expected_report=Tn4Frame(2, 1, bytes.fromhex(expected)),
                    expected_identity=who,
                    preview=False,
                )
                assert result.status is NativeWriteStatus.CONFIRMED

    async def test_indexed_plant_io_and_setpoint_use_independent_ports(self) -> None:
        old = _block(1, "31 40000000", "2c00", "6e7311cb 2c00ff 0008 8c07 0000 6009")
        script = (
            _block(4, "2a 80000000", "0000", "6e72a209 00003f a79601 b60402"),
            _block(4, "2a 80000000", "4400", "6e72a206 440007 81 4523", "81"),
            (
                4,
                "1f600002 43a5",
                (
                    "5f52a20d 43a5e702 410042caff00 08 3412",
                    "5f52a20e 43a5a302 580059350000 01 0100 e4",
                ),
            ),
            _block(1, "31 40000000", "0000", "6e7311c9 00003f ee8a01 760402"),
            _block(1, "31 40000000", "2600", "6e7311c4 260001 02"),
            old,
            old,
            (1, "6df0000c 3107 2c00 7008 8c07 0000 6009", ()),
            _block(1, "31 40000000", "2c00", "6e7311c5 2c0003 7008"),
        )
        async with _gateway(script) as manager:

            async def change_setpoint() -> None:
                edit = await manager.write_setpoint_target(
                    1,
                    _SETPOINT,
                    SetpointTargetChange(
                        SetpointApplication.DHW,
                        SetpointSlot.WAKE_OCCUPIED,
                        55,
                    ),
                    preview=False,
                )
                assert edit.status is NativeWriteStatus.CONFIRMED
                assert edit.readback is not None and edit.readback.port == 1
                assert (
                    edit.readback.require_report().decoded["wake_occupied_raw"] == 2160
                )

            product, _ = await asyncio.gather(
                manager.read_block_group(4, Tn4BlockQuery(_PLANT, 0)),
                change_setpoint(),
            )
            pump = await manager.read_block_group(
                4,
                Tn4BlockQuery(_PLANT, 0x44, 0x81),
            )
            directory = await manager.read_status(
                4,
                NativeStatusQuery.io(0x43, 0xA5),
                peer=_PLANT,
            )
            state = NativeSnapshot((product, pump), (directory,)).observed_state()
            plant = state.plant_registers(Tn4Path(4, _PLANT.subnet, _PLANT.node))
            assert plant is not None
            assert [(r.selector, r.hours) for r in plant.runtimes] == [(0x81, 0x2345)]
            book = IoDirectory.from_batch(directory)
            assert book.complete and book.advertised_count == 2
            assert [(c.sample.channel, c.sample.value) for c in book.channels] == [
                (0xA3, 1),
                (0xE7, 0x1234),
            ]
            assert book.channels[0].frame.decoded["extension_hex"] == "e4"

    async def test_peer_counters_use_the_device_local_selector(self) -> None:
        script = (
            _block(4, "2a 80000000", "0000", "6e72a209 00003f aa9601 b90402"),
            _block(4, "2a 80000000", "4800", "6e72a206 480085 01fe07", "01"),
            _block(4, "2a 80000000", "4900", "6e72a208 49001f 01 00 09 04 02", "01"),
            _block(4, "2a 80000000", "6200", "6e72a207 62000f 34560080"),
        )
        async with _gateway(script) as manager:
            identity = await manager.read_block_group(4, Tn4BlockQuery(_PLANT, 0))
            assert identity.require_report().decoded["model"] == "406"
            reports = [
                await manager.read_block_group(
                    4,
                    Tn4BlockQuery(_PLANT, block, selector),
                )
                for block, selector in ((0x48, 1), (0x49, 1), (0x62, None))
            ]
            assert all(not report.missing_nodes for report in reports)
            assert NativeSnapshot((identity, *reports), ()).peer_links == (
                (
                    Tn4Path(4, _PLANT.subnet, _PLANT.node),
                    PeerLinkCounters(
                        (PeerBusErrors(1, None, 254, None, None, None, None, 7),),
                        (PeerBusEvents(1, 0, 9, 4, 2),),
                        0x80005634,
                    ),
                ),
            )

    async def test_setpoint_refuses_changed_application_and_checks_off_readback(
        self,
    ) -> None:
        def read(block: str, reply: str) -> Exchange:
            return _block(1, "31 40000000", block, reply)

        identify = read("0000", "6e7311c9 00003f ee8a01 760402")
        secondary = read("2b00", "6e7311c7 2b000f 4e07 f406")
        script = (
            identify,
            read("2600", "6e7311c4 260001 02"),  # Now a DHW controller, not a hot tub.
            identify,
            read("2600", "6e7311c4 260001 01"),
            read("2a00", "6e7311cb 2a00ff 4e07 f406 4605 6207"),
            secondary,
            secondary,
            (1, "6df00008 3107 2b00 4e07 d804", ()),
            read("2b00", "6e7311c5 2b000c f406"),  # ACK without applying Off.
        )
        async with _gateway(script) as manager:
            change = SetpointTargetChange(
                SetpointApplication.HOT_TUB,
                SetpointSlot.SLEEP,
                None,
            )
            with self.assertRaisesRegex(ValueError, "confirm the selected application"):
                await manager.write_setpoint_target(1, _SETPOINT, change, preview=False)
            result = await manager.write_setpoint_target(
                1,
                _SETPOINT,
                change,
                preview=False,
            )
            assert result.tx_result and result.tx_result.status is TxStatus.ACK
            assert result.status is NativeWriteStatus.DIFFERENT
            assert (
                result.readback
                and result.readback.require_report().decoded["sleep_raw"] == 1780
            )

    async def test_plant_topology_resolves_each_loop_with_forwarded_reports(
        self,
    ) -> None:
        boiler = Tn4Path(3, 0x45, 31)
        mix = Tn4Path(2, 0x56, 31)
        statuses = (
            "7cf457c9 bc07 00c0 9828 2211 fe",
            "7cf567c9 0807 00c0 1426 4400 01",
        )
        script = (
            (3, "3f700000", ("7ff457c2 4556", *statuses)),
            (2, "3f700000", ("7ff567c2 4556", *statuses)),
            _block(3, "45 00000040", "0000", "6e7457c9 00003f a79601 b60402"),
            _block(2, "56 00000040", "0000", "6e7567c9 00003f a79601 b60402"),
            _block(3, "45 00000040", "2400", "6e7457c5 240041 00 02"),
            _block(2, "56 00000040", "0200", "6e7567c5 020003 85 31"),
        )
        state = Tn4State()
        async with _gateway(script) as manager, manager.peer_capture((2, 3)) as capture:
            query = NativeStatusQuery(StatusRequest.MASTER)
            for path, register in ((boiler, 0x24), (mix, 0x02)):
                response = await manager.read_status(path.port, query)
                assert (
                    response.answered
                    and response.reports[0].message.source == path.address
                )
                async with asyncio.timeout(3):
                    while sum(
                        s.port == path.port and s.master is not None
                        for s in state.water_sources
                    ) < len(statuses):
                        state.observe(await capture.read())
                for block in (0, register):
                    await manager.read_block(
                        path.port,
                        Tn4BlockQuery(path.address, block),
                    )

            async with asyncio.timeout(3):
                while any(
                    state.block(path, block) is None
                    for path, block in ((boiler, 0x24), (mix, 0x02))
                ):
                    state.observe(await capture.read())

        assert len(state.water_sources) == 4 and state.dropped == 0
        (plant,) = state.water_systems(ports=(2, 3))
        first, second = plant.loops
        assert first.source and (first.source.port, first.source.address) == (
            boiler.port,
            boiler.address,
        )
        assert first.source.master and first.source.master.value.supply_f == 113
        assert second.source and (second.source.port, second.source.address) == (
            mix.port,
            mix.address,
        )
        assert second.source.master and second.source.master.value.supply_f == 95
        dhw = state.plant_registers(boiler)
        reset = state.plant_registers(mix)
        assert dhw and dhw.report(0x24) and dhw.report(0x02) is None
        assert reset and reset.report(0x02) and reset.report(0x24) is None

    async def test_cold_watch_finds_a_quiet_thermostat_from_the_master_subnet(
        self,
    ) -> None:
        path = Tn4Path(3, 0x45, 0)
        quiet = Tn4Path(3, 0x45, 5)
        script = (
            (3, "32700000", ("72f45002 fa05", "7cf45009 bc07 00c0 9828 2211 fe")),
            (3, "3f700000", ("7ff45001 45",)),
            (
                3,
                "6d70000b 0000 45 ffffff7f 00000000",
                ("6e745149 00003f 9d8f01 9c0402",),
            ),
            _block(3, "45 10000000", "0300", "6e745144 030001 01"),
        )
        observed: asyncio.Future[Tn4State] = asyncio.get_running_loop().create_future()

        def change(peer: Tn4Path, state: Tn4State) -> None:
            if (
                peer == quiet
                and (climate := state.climate(quiet)) is not None
                and climate.setup.mode is ThermostatMode.HEAT
                and not observed.done()
            ):
                observed.set_result(state)

        async with (
            _gateway(script) as manager,
            manager.native_session((3,)) as session,
            asyncio.TaskGroup() as tasks,
        ):
            watch = tasks.create_task(
                watch_native(
                    session,
                    schedules=False,
                    thermostat_targets=False,
                    thermostat_sensors=False,
                    on_change=change,
                ),
            )
            # Seed unsolicited loop telemetry on the running Normal link.
            outdoor = await manager.read_status(
                3,
                NativeStatusQuery(StatusRequest.OUTDOOR),
            )
            assert outdoor.answered
            # The endpoint bounds the whole scenario. Bus time advances only
            # while the emulated CPU is scheduled, not in host wall-clock time.
            state = await observed
            (plant,) = state.water_systems(ports=(3,))
            source = plant.loops[0].source
            assert source and source.address == path.address
            assert source.master and source.master.value.supply_f == 113
            watch.cancel()

    async def test_header_only_presence_selects_the_local_thermostat_read_route(
        self,
    ) -> None:
        local = Tn4Path(3, 0x45, 5)
        mirror = Tn4Path(2, 0x45, 5)
        report = "6e745149 00003f 9d8f01 9c0402"  # 527 thermostat.
        partial = "6e745148 00001f 9d8f01 9c04"  # Z missing.
        different = "6e745149 00003f 8e9a01 c60402"  # 553 thermostat.
        script = (
            (3, "3f700000", ("7ff457c0",)),
            (2, "3f700000", ("7ff677c0",)),
            _block(2, "45 10000000", "0000", report),
            _block(3, "45 10000000", "0000", report),
            _block(3, "45 10000000", "0300", "6e745144 030001 01"),
            _block(3, "45 10000000", "0000", partial),
            _block(3, "45 10000000", "0000", different),
        )
        state = Tn4State()
        async with _gateway(script) as manager, manager.peer_capture((2, 3)) as capture:
            for port in (3, 2):
                result = await manager.read_status(
                    port,
                    NativeStatusQuery(StatusRequest.MASTER),
                )
                assert result.answered and result.reports[0].message.payload == b""
            for path in (mirror, local):
                await manager.read_block(path.port, Tn4BlockQuery(path.address, 0))

            async with asyncio.timeout(5):
                while any(state.identity(p) is None for p in (local, mirror)):
                    state.observe(await capture.read())

            (observed,) = state.device_routes(ports=(2, 3))
            preferred = observed.preferred
            assert preferred is not None and preferred == local
            assert observed.paths == (mirror, local)
            assert not state.has_master_announcement(preferred.port)  # No hydronic map.
            sample = await manager.read_block(
                preferred.port,
                Tn4BlockQuery(preferred.address, 3),
            )
            assert sample.port == local.port and sample.decoded["mode_setting"] == 1
            expected = state.identity(preferred)
            assert expected is not None
            for seen in (
                DeviceIdentity(102301, 1180, None, None),
                DeviceIdentity(105102, 1222, 2, None),
            ):
                with self.assertRaises(DeviceIdentityMismatchError) as raised:
                    await manager.write_thermostat_target(
                        preferred.port,
                        preferred.address,
                        ThermostatTargetChange(
                            ThermostatTarget.HEAT,
                            TargetSlot.WAKE,
                            23,
                        ),
                        expected_identity=expected,
                        preview=False,
                    )
                assert raised.exception.expected == expected
                assert raised.exception.observed == seen
