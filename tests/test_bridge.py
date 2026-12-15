from __future__ import annotations

import asyncio
import binascii
import errno
import json
import struct
import unittest
from contextlib import asynccontextmanager
from functools import partial
from hashlib import sha256
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from unittest.mock import patch

from tekmar_tn4 import (
    AlertInput,
    AlertInputReading,
    BridgeClient,
    BridgeManagement,
    ConnectionClosedError,
    FirmwareBundle,
    FirmwareInfo,
    FirmwareTarget,
    GatewayEndpoint,
    Packet,
    PeerFirmwareError,
    ProtocolError,
    RxFlag,
    StockFirmwareError,
    TekmarTn4Client,
    Tn4Frame,
    TrpcMethod,
    TrpcPacket,
    TxResult,
    TxStatus,
    UpdateInProgressError,
    install_firmware,
    open_gateway,
)
from tekmar_tn4.cli import build_parser, run
from tekmar_tn4.firmware import provision_if_rom
from tekmar_tn4.protocol.tpck import serialize
from tekmar_tn4.wire_trace import observe_bridge_packets

from .isp_rom import TEST_CODE, ProgrammingRom

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    type Handler = Callable[
        [asyncio.StreamReader, asyncio.StreamWriter],
        Awaitable[None],
    ]


def _sealed(image: bytearray, code: bytes = b"") -> bytes:
    image[4064:4096] = sha256(image[:4064]).digest()
    struct.pack_into("<I", image, 0x1040, len(image) + len(code) + 44)
    content = bytes(image) + code + struct.pack("<8sI", b"TN4IMG01", len(code))
    return content + sha256(content).digest()


@asynccontextmanager
async def listen(handler: Handler) -> AsyncIterator[GatewayEndpoint]:
    tasks: list[asyncio.Task[None]] = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await handler(reader, writer)
        finally:
            writer.close()
            await writer.wait_closed()

    def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        tasks.append(asyncio.create_task(serve(reader, writer)))

    async with await asyncio.start_server(accept, "127.0.0.1", 0) as server:
        try:
            yield GatewayEndpoint.tcp(
                "127.0.0.1",
                server.sockets[0].getsockname()[1],
                baudrate=187500,
            )
        finally:
            await asyncio.gather(*tasks)


def management(method: int, service: int, body: bytes = b"") -> bytes:
    return serialize(
        Packet(6, bytes([service]) + struct.pack("<I", 0x544BF000 + method) + body),
    )


RAW_CAPABILITIES = management(1, 4, bytes([8, 0, 5, 3]))


def build_record(
    revision: str = "unversioned",
    model: int = 482,
    profile: int = 2,
) -> bytes:
    return struct.pack(
        "<8sHH40s",
        b"TEKMARFW",
        model,
        profile,
        revision.encode("ascii"),
    )


def raw_wire(data: bytes) -> bytes:
    return serialize(Packet(1, data), literal_header=True)


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    async def test_normal_disconnect_is_not_a_read_deadline(self) -> None:
        received = asyncio.Event()

        async def idle(
            reader: asyncio.StreamReader,
            _writer: asyncio.StreamWriter,
        ) -> None:
            await reader.readexactly(1)
            received.set()
            await reader.read()

        for deadline in (None, 1):
            received.clear()
            async with (
                asyncio.timeout(3),
                listen(idle) as endpoint,
                endpoint.connect() as wire,
                BridgeClient(wire).normal(select_mode=False) as client,
                client.session.reports() as reports,
            ):
                self.assertIsNone(await client.session.read_packet(timeout=0.01))
                read = asyncio.create_task(
                    client.session.read_message(timeout=deadline),
                )
                request = asyncio.create_task(
                    client.request_response(
                        TrpcMethod.PROTOCOL_VERSION,
                        timeout=deadline,
                    ),
                )
                await received.wait()
                error = TimeoutError(errno.ETIMEDOUT, "connection timed out")
                wire.reader.set_exception(error)
                for waiter in (read, request, anext(reports)):
                    with self.assertRaises(ConnectionClosedError) as caught:
                        await waiter
                    self.assertIs(caught.exception.__cause__, error)

    async def test_normal_write_failure_is_not_a_missing_reply(self) -> None:
        async def idle(
            reader: asyncio.StreamReader,
            _writer: asyncio.StreamWriter,
        ) -> None:
            await reader.read()

        error = TimeoutError(errno.ETIMEDOUT, "socket write timed out")
        async with (
            asyncio.timeout(3),
            listen(idle) as endpoint,
            endpoint.connect() as wire,
            BridgeClient(wire).normal(select_mode=False) as client,
        ):
            with (
                patch.object(type(wire), "write", side_effect=error) as write,
                self.assertRaises(ConnectionClosedError) as caught,
            ):
                await client.request_response(TrpcMethod.PROTOCOL_VERSION, timeout=None)
            self.assertIs(caught.exception.__cause__, error)
            write.assert_awaited_once()

    def test_485_alert_reports(self) -> None:
        for data, expected in (
            ("02 00100000 0000", AlertInputReading(AlertInput.INPUT_1, active=False)),
            ("02 00100000 0101", AlertInputReading(AlertInput.INPUT_2, active=True)),
            ("04 00100000 02ff", AlertInputReading(AlertInput.INPUT_3, None)),
            ("03 00100000 0001", None),
            ("01 00100000 00", None),
            ("02 01100000 0001", None),
            ("02 00100000 0002", None),
            ("02 00100000 0301", None),
            ("02 00100000 00", None),
            ("02 00100000 000100", None),
        ):
            with self.subTest(data=data):
                packet = TrpcPacket.from_bytes(bytes.fromhex(data))
                assert AlertInputReading.from_message(packet) == expected

    async def test_485_reads_local_contacts_only_on_the_matching_board(self) -> None:
        for model, wrong_echo in ((482, False), (485, True), (485, False)):
            with self.subTest(model=model, wrong_echo=wrong_echo):
                await self.check_alert_reads(model, wrong_echo=wrong_echo)

    async def check_alert_reads(self, model: int, *, wrong_echo: bool) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            probe = management(4, 1)
            assert await reader.readexactly(len(probe)) == probe
            writer.write(management(4, 4, build_record(model=model, profile=1)))
            if model == 485:
                for channel, value in enumerate((0, 0xFF, 1)):
                    query = serialize(
                        Packet(6, bytes.fromhex("0100100000") + bytes([channel])),
                    )
                    assert await reader.readexactly(len(query)) == query
                    body = bytes((channel + int(wrong_echo), value))
                    writer.write(
                        serialize(Packet(6, bytes.fromhex("0400100000") + body)),
                    )
                    if wrong_echo:
                        break
            assert not await reader.read()

        async with listen(app) as endpoint, asyncio.timeout(3):
            assert endpoint.port is not None
            async with TekmarTn4Client.tcp(endpoint.address, endpoint.port) as client:
                manager = BridgeManagement(client)
                if model != 485 or wrong_echo:
                    with self.assertRaises(ProtocolError):
                        await manager.read_alert_inputs()
                else:
                    assert await manager.read_alert_inputs() == (
                        AlertInputReading(AlertInput.INPUT_1, active=False),
                        AlertInputReading(AlertInput.INPUT_2, None),
                        AlertInputReading(AlertInput.INPUT_3, active=True),
                    )

    async def test_plain_capabilities_retries_at_either_rate(self) -> None:
        for rate in (9600, 187500):
            with self.subTest(rate=rate):
                await self.check_acquisition(rate)

    async def check_acquisition(self, rate: int) -> None:
        probe = management(1, 1)

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            assert await reader.readexactly(len(probe)) == probe
            # An unrelated report is neither a probe reply nor evidence of stock/ISP.
            writer.write(management(12, 2))
            for _ in range(2):
                assert await reader.readexactly(len(probe)) == probe
            writer.write(RAW_CAPABILITIES)
            assert not await reader.read()

        async with listen(app) as endpoint, asyncio.timeout(4):
            assert endpoint.port is not None
            async with GatewayEndpoint.tcp(
                endpoint.address,
                endpoint.port,
                baudrate=rate,
            ).connect() as wire:
                await BridgeClient(wire).identify()

    async def test_normal_endpoint_never_replays_an_unconfirmed_write(self) -> None:
        connections = 0
        probe = management(1, 1)
        update = serialize(Packet(6, bytes.fromhex("00 27010000 010002")))

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            nonlocal connections
            connections += 1
            assert await reader.readexactly(len(probe)) == probe
            if connections == 1:
                writer.write(RAW_CAPABILITIES)
                assert await reader.readexactly(len(update)) == update
                return  # Disconnect after receipt but before acknowledging.
            if connections == 2:
                writer.write(management(1, 4, bytes([8, 1, 5, 3])))
                assert not await reader.read()
                return
            writer.write(RAW_CAPABILITIES)
            assert await reader.readexactly(len(probe)) == probe
            writer.write(RAW_CAPABILITIES)
            assert not await reader.read()

        async with listen(app) as endpoint, asyncio.timeout(3):
            assert endpoint.port is not None
            client = BridgeClient.reconnecting_normal(
                GatewayEndpoint.tcp(endpoint.address, endpoint.port),
            )
            async with client:
                with self.assertRaises(ConnectionClosedError):
                    await client.set_mode(1, 2)
            with self.assertRaisesRegex(ConnectionClosedError, "Raw mode"):
                await client.open()
            async with client:
                assert await BridgeManagement(client).capabilities() is not None
            assert connections == 3

    async def test_cancelled_mode_entry_restores_before_closing(self) -> None:
        for base in (True, False):
            with self.subTest(base=base):
                await self.check_cancelled_mode_entry(base=base)

    async def check_cancelled_mode_entry(self, *, base: bool) -> None:
        accepted, release, restoring, restored = (asyncio.Event() for _ in range(4))
        profile = bytes([1, 0 if base else 1])

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            caps = management(1, 1)
            assert await reader.readexactly(len(caps)) == caps
            writer.write(RAW_CAPABILITIES)
            request = management(2, 0, profile)
            assert await reader.readexactly(len(request)) == request
            accepted.set()
            await release.wait()
            writer.write(management(2, 3, profile))
            normal = management(2, 0, bytes(2))
            assert await reader.readexactly(len(normal)) == normal
            restoring.set()
            await restored.wait()
            writer.write(management(2, 3, bytes(2)))

        async with (
            listen(app) as endpoint,
            endpoint.connect() as wire,
            asyncio.timeout(4),
        ):
            bridge = BridgeClient(wire)
            await bridge.identify()

            async def borrow() -> None:
                async with bridge.base_stream() if base else bridge.stream():
                    self.fail("a cancelled borrower must not enter Raw")

            task = asyncio.create_task(borrow())
            await accepted.wait()
            task.cancel()
            release.set()
            await restoring.wait()
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            restored.set()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_stock_requires_null_capabilities_and_real_protocol_reply(
        self,
    ) -> None:
        async def stock(
            version: bytes,
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            caps = management(1, 1)
            assert await reader.readexactly(len(caps)) == caps
            writer.write(serialize(Packet(6, bytes.fromhex("0400000000"))))
            query = serialize(Packet(6, bytes.fromhex("018f0100000000")))
            assert await reader.readexactly(len(query)) == query
            writer.write(serialize(Packet(6, bytes.fromhex("048f010000") + version)))
            assert not await reader.read()

        for version, expected in (
            (b"\x03\0", StockFirmwareError),
            (b"\xff", ProtocolError),
        ):
            async with listen(partial(stock, version)) as address:
                assert address.port is not None
                async with GatewayEndpoint.tcp(
                    address.address,
                    address.port,
                ).connect() as wire:
                    with self.assertRaises(expected) as error:
                        await BridgeClient(wire).identify()
                    assert type(error.exception) is expected

    async def test_wire_observer_belongs_to_the_connection(self) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            request = management(4, 1)
            while await reader.read(len(request)):
                writer.write(management(4, 4, build_record()))

        packets: list[tuple[Packet, bool, bool]] = []
        async with listen(app) as endpoint, endpoint.connect() as wire:
            with observe_bridge_packets(
                lambda p, tx, literal: packets.append((p, tx, literal)),
            ):
                bridge = BridgeClient(wire)
            await asyncio.create_task(bridge.revision())
            await BridgeClient(wire).revision()
        key = bytes.fromhex("04f04b54")
        assert packets == [
            (Packet(6, b"\x01" + key), True, False),
            (Packet(6, b"\x04" + key + build_record()), False, False),
        ]

    async def test_reconnect_learns_raw_header_before_reading_past_caps(self) -> None:
        record = Packet(1, bytes(6) + bytes.fromhex("1230002a ca352f") + bytes(40))
        capture = raw_wire(record.data)
        assert capture[:3] == bytes.fromhex("ca3501")

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            request = management(1, 1)
            assert await reader.readexactly(len(request)) == request
            # Ignore a bad captured checksum before identification.
            writer.write(
                b"\xca\x01\x01\x00\xff\x35"
                + management(1, 4, bytes([8, 1, 5, 3]))
                + capture,
            )
            build = management(4, 1)
            assert await reader.readexactly(len(build)) == build
            writer.write(management(4, 4, build_record()))

        packets: list[tuple[Packet, bool, bool]] = []
        async with listen(app) as endpoint, endpoint.connect() as wire:
            with observe_bridge_packets(
                lambda p, tx, literal: packets.append((p, tx, literal)),
            ):
                bridge = BridgeClient(wire)
            await bridge.identify()
            assert await bridge.revision() is None
        assert (record, False, True) in packets

    def setUp(self) -> None:
        # Exercise two flash pages and real image validation without a binary fixture.
        resources = Path(self.enterContext(TemporaryDirectory()))
        image = bytearray(5120)
        vectors = [0xE59FF018] * 8
        vectors[5] = (-7 * vectors[0]) & 0xFFFFFFFF
        struct.pack_into("<16I", image, 0, *vectors, 0x200, *range(0x1004, 0x1020, 4))
        struct.pack_into("<16I", image, 4096, *vectors, *([0x1200] * 8))
        image[0x1FC:0x200] = b"\xff" * 4
        (resources / "_images").mkdir()
        self.target = FirmwareTarget.LATE_482
        self.image_path = resources / "_images/482-late.bin"
        for target in FirmwareTarget:
            struct.pack_into("<8sHH", image, 0x100, b"TN4BOOT1", *target.value)
            image[0x1100:0x1134] = build_record("1" * 40, *target.value)
            path = resources / "_images" / f"{target.slug}.bin"
            code = b"test" if target is FirmwareTarget.EARLY_482 else b""
            path.write_bytes(_sealed(image, code))
        self.enterContext(patch("tekmar_tn4.firmware.files", return_value=resources))
        self.enterContext(
            patch("tekmar_tn4._isp_inspection._load_inspector", return_value=TEST_CODE),
        )

    async def booted(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        revision: str,
        *,
        coordinated: bool = False,
    ) -> None:
        caps = management(1, 1)
        assert await reader.readexactly(len(caps)) == caps
        ports = self.target.ports
        if coordinated:
            writer.write(management(1, 4, bytes([8, 0, ports, 3, 0, 32])))
        elif self.target is FirmwareTarget.GATEWAY_485 and revision == "f" * 40:
            writer.write(management(1, 4, bytes([7, 0, 0, 2])))
        else:
            writer.write(
                management(
                    1,
                    4,
                    bytes([7 if revision == "f" * 40 else 8, 0, ports, 3]),
                ),
            )
        request = management(4, 1)
        if first := await reader.read(1):
            assert first + await reader.readexactly(len(request) - 1) == request
            writer.write(management(4, 4, build_record(revision, *self.target.value)))

    async def test_custom_panel_stream_and_echo(self) -> None:
        high = 1 << 31

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            if (first := await reader.readexactly(1)) == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            for method, request, reply in [
                (
                    7,
                    management(7, 1),
                    management(
                        7,
                        4,
                        struct.pack("<7I", 1, 1, high, high + 1, 0, 0, 0),
                    ),
                ),
                (
                    10,
                    management(10, 1),
                    management(
                        10,
                        4,
                        struct.pack("<12I", 0xFFFFFFFF, 4, *([3] * 5), *([0] * 5)),
                    ),
                ),
                (
                    10,
                    management(10, 1),
                    management(
                        10,
                        4,
                        struct.pack("<12I", 2, 9, 3, 3, high + 3, 3, 3, *range(5)),
                    ),
                ),
                (2, management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")),
                (9, management(9, 0, bytes([0])), management(9, 3, bytes([0]))),
            ]:
                assert await reader.readexactly(len(request)) == request, method
                writer.write(reply)
            body = bytes.fromhex("12300001a5")
            send = raw_wire(bytes([0, 0]) + bytes(4) + body)
            assert await reader.readexactly(len(send)) == send
            writer.write(raw_wire(bytes(6) + body + bytes(1)))
            writer.write(raw_wire(bytes([2, 0, 0])))
            mode = management(2, 0, bytes(2))
            assert await reader.readexactly(len(mode)) == mode
            writer.write(management(2, 3, bytes(2)))
            for port in range(5):
                req = management(3, 1, bytes([port]))
                assert await reader.readexactly(len(req)) == req
                writer.write(management(3, 4, bytes([(port + 1) % 5]) + bytes(8)))
                writer.write(
                    management(3, 4, struct.pack("<BII", port, high + port, high + 1)),
                )

        async with listen(app) as endpoint, open_gateway(endpoint) as client:
            assert isinstance(client, BridgeClient)
            panel = await client.panel()
            assert (panel.inputs, panel.test_presses, panel.dip_changes) == (
                1,
                high,
                high + 1,
            )
            assert await client.probe(duration=0.001) == (3, 5, 4, 0, 1, 2, 3, 4)
            async with client.stream() as stream:
                result = await stream.send(0, bytes.fromhex("12300001a5"))
                assert result == TxResult(0, TxStatus.ACK)
                frame = await stream.read()
                assert (
                    isinstance(frame, Tn4Frame)
                    and frame.message_id == 0x123
                    and frame.decoded == {}
                )
            assert stream.diagnostics[0].invalid_dropped == high + 1
            assert stream.diagnostics[4].valid_dropped == high + 4
            assert set(stream.diagnostics) == set(range(5))

    async def test_normal_inventory_borrows_the_negotiated_link(self) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            mode = management(2, 0, bytes(2))
            assert await reader.readexactly(len(mode)) == mode
            writer.write(management(6, 3, struct.pack("<IB", 0x544BF002, 1)))
            assert await reader.readexactly(len(mode)) == mode
            writer.write(management(2, 3, bytes(2)))
            walk = serialize(Packet(6, bytes.fromhex("01670100000000")))
            assert await reader.readexactly(len(walk)) == walk
            for address in (23, 1102, 0):
                frame = serialize(Packet(6, struct.pack("<BIH", 4, 0x167, address)))
                writer.write(frame[:3])
                await writer.drain()
                writer.write(frame[3:])
            build = management(4, 1)
            assert await reader.readexactly(len(build)) == build
            writer.write(management(4, 4, build_record()))

        async with listen(app) as endpoint, endpoint.connect() as wire:
            bridge = BridgeClient(wire)
            async with bridge.normal(select_mode=True) as client:
                assert client.reports_configured_mode
                with self.assertRaises(ProtocolError):
                    await bridge.revision()
                assert await client.get_inventory_addresses() == (23, 1102)
            with self.assertRaises(ConnectionClosedError):
                await client.open()
            assert await bridge.revision() is None

    async def test_raw_exit_drains_a_result_before_reusing_link(self) -> None:
        sent = asyncio.Event()
        body = bytes.fromhex("12300024 ca352f") + bytes(33)
        raw_frame = raw_wire(bytes(6) + body + b"\x01")
        assert raw_frame[:3] == bytes.fromhex("ca2f01")

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            for request, reply in (
                (
                    management(1, 1),
                    RAW_CAPABILITIES,
                ),
                (
                    management(2, 0, b"\x01\x01"),
                    management(2, 3, b"\x01\x01") + raw_frame,
                ),
                (management(9, 0, b"\0"), management(9, 3, b"\0")),
            ):
                assert await reader.readexactly(len(request)) == request
                writer.write(reply)
            send = raw_wire(b"\0\x01" + bytes(4) + body)
            assert await reader.readexactly(len(send)) == send
            sent.set()
            normal = management(2, 0, bytes(2))
            assert await reader.readexactly(len(normal)) == normal
            writer.write(
                management(6, 3, struct.pack("<IB", 0x544BF002, 1))
                + raw_wire(b"\x02\x01\0"),
            )
            assert await reader.readexactly(len(normal)) == normal
            writer.write(management(2, 3, bytes(2)))
            build = management(4, 1)
            assert await reader.readexactly(len(build)) == build
            writer.write(management(4, 4, build_record()))

        async with (
            listen(app) as endpoint,
            endpoint.connect() as wire,
            asyncio.timeout(3),
        ):
            bridge = BridgeClient(wire)
            await bridge.identify()
            async with bridge.stream(diagnostics=False) as stream:
                sample = await stream.read()
                assert isinstance(sample, Tn4Frame)
                assert sample == Tn4Frame(0, 0, body) and sample.rx_flags == RxFlag.ACK
                pending = asyncio.create_task(stream.send(1, body))
                await sent.wait()
                waiting = asyncio.create_task(stream.read())
            assert await pending == TxResult(1, TxStatus.ACK)
            with self.assertRaises(ConnectionClosedError):
                await waiting
            with self.assertRaises(ConnectionClosedError):
                await stream.send(1, body)
            assert await bridge.revision() is None

    async def test_cli_send_completes_without_rx_capture(self) -> None:
        body = bytes.fromhex("12300000")

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            if (first := await reader.readexactly(1)) == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            for request, reply in (
                (management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")),
                (management(9, 0, b"\0"), management(9, 3, b"\0")),
                (
                    raw_wire(b"\0\x01" + bytes(4) + body),
                    raw_wire(b"\x02\x01\0"),
                ),
                (management(2, 0, bytes(2)), management(2, 3, bytes(2))),
            ):
                assert await reader.readexactly(len(request)) == request
                writer.write(reply)

        async with listen(app) as endpoint, asyncio.timeout(3):
            stdout = StringIO()
            args = build_parser().parse_args(
                [
                    "send",
                    "1",
                    body.hex(),
                    "--tcp",
                    f"{endpoint.address}:{endpoint.port}",
                    "--baudrate",
                    "9600",
                    "--json",
                ],
            )
            assert await run(args, stdout=stdout) == 0
            assert json.loads(stdout.getvalue()) == {
                "tx_result": {"port": 1, "status": "ACK", "reason": None},
            }

    async def test_cli_read_block_reports_the_selected_sensor_over_tcp(self) -> None:
        request = bytes.fromhex("6d70000b c60012 04000000 05000000")
        report = bytes.fromhex("6e7128c6 c60007 053412")

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            if (first := await reader.readexactly(1)) == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            for cmd, reply in (
                (management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")),
                (management(9, 0, b"\x04"), management(9, 3, b"\x04")),
                (
                    raw_wire(b"\0\x02" + bytes(4) + request),
                    raw_wire(b"\x02\x02\0")
                    + raw_wire(bytes.fromhex("000207000000") + report + bytes(1)),
                ),
                (management(2, 0, bytes(2)), management(2, 3, bytes(2))),
            ):
                assert await reader.readexactly(len(cmd)) == cmd
                writer.write(reply)

        async with listen(app) as endpoint, asyncio.timeout(3):
            stdout = StringIO()
            args = build_parser().parse_args(
                [
                    "read-block",
                    "2",
                    "0x12",
                    "3",
                    "0xc6",
                    "--selector",
                    "5",
                    "--raw",
                    "--ack",
                    "--tcp",
                    f"{endpoint.address}:{endpoint.port}",
                    "--json",
                ],
            )
            assert args.timeout == 25
            assert await run(args, stdout=stdout) == 0
            result = json.loads(stdout.getvalue())
            assert result["port"] == 2 and result["timestamp_ms"] == 7
            assert result["body"] == report.hex()
            assert result["fields"]["sensor_id"] == 5
            assert result["fields"]["slab_high_raw"] == 0x1234

    async def test_cli_write_previews_by_default_and_returns_actual_readback(
        self,
    ) -> None:
        request = bytes.fromhex("6d70000b 050012 04000000 00000000")
        update = bytes.fromhex("6df00009 1203 0500 112233442f")
        before = bytes.fromhex("6e7128c8 05001f 1122334455")
        clamped = bytes.fromhex("6e7128c8 05001f 112233442e")
        ack = raw_wire(bytes.fromhex("020100"))

        def capture(body: bytes) -> bytes:
            return raw_wire(bytes.fromhex("000107000000") + body + bytes(1))

        async def exchange(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
            *,
            confirm: bool,
        ) -> None:
            if (first := await reader.readexactly(1)) == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            steps = [
                (management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")),
                (management(9, 0, b"\0"), management(9, 3, b"\0")),
                (raw_wire(b"\0\x01" + bytes(4) + request), ack + capture(before)),
            ]
            if confirm:
                steps.extend(
                    (
                        (raw_wire(b"\0\x01" + bytes(4) + update), ack),
                        (
                            raw_wire(b"\0\x01" + bytes(4) + request),
                            ack + capture(clamped),
                        ),
                    ),
                )
            steps.append((management(2, 0, bytes(2)), management(2, 3, bytes(2))))
            for outgoing, incoming in steps:
                assert await reader.readexactly(len(outgoing)) == outgoing
                writer.write(incoming)

        for confirm in (False, True):
            async with (
                listen(partial(exchange, confirm=confirm)) as endpoint,
                asyncio.timeout(3),
            ):
                stdout = StringIO()
                args = build_parser().parse_args(
                    [
                        "write-block",
                        "--raw",
                        "1",
                        "0x12",
                        "3",
                        "0x05",
                        "away=47",
                        "--tcp",
                        f"{endpoint.address}:{endpoint.port}",
                        "--json",
                        *(["--confirm"] if confirm else []),
                    ],
                )
                assert await run(args, stdout=stdout) == int(confirm)
                result = json.loads(stdout.getvalue())
                assert result["proposed"] == update.hex()
                assert result["before"]["body"] == before.hex()
                if confirm:
                    assert (
                        result["status"] == "different" and result["tx_status"] == "ACK"
                    )
                    assert result["readback"]["reports"][0]["body"] == clamped.hex()
                else:
                    assert result["status"] == "preview"
                    assert result["tx_status"] is None and result["readback"] is None

    async def test_cli_snowmelt_reads_configuration_and_reports_missing_status_keys(
        self,
    ) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            if (first := await reader.readexactly(1)) == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            mode = management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")
            mask = management(9, 0, b"\0"), management(9, 3, b"\0")
            steps = [mode, mask]
            for outgoing, report in (
                ("6d70000b d00014 04000000 00000000", "6e7148c5 d000030400"),
                ("6d70000b c10014 04000000 00000000", "6e7148c4 c1000108"),
                ("17f00004 3a021922", "57e148c5 4201190200"),
            ):
                steps.append(
                    (
                        raw_wire(bytes([0, 1]) + bytes(4) + bytes.fromhex(outgoing)),
                        raw_wire(bytes([2, 1, 0]))
                        + raw_wire(
                            bytes.fromhex("000101000000" + report + "00"),
                        ),
                    ),
                )
            steps.append((management(2, 0, bytes(2)), management(2, 3, bytes(2))))
            for command, reply in steps:
                assert await reader.readexactly(len(command)) == command
                writer.write(reply)

        async with listen(app) as endpoint, asyncio.timeout(4):
            out = StringIO()
            args = build_parser().parse_args(
                [
                    "read-status",
                    "snowmelt",
                    "--raw",
                    "1",
                    "0x14",
                    "3",
                    "--keys",
                    "1922",
                    "--timeout",
                    "0.12",
                    "--json",
                    "--tcp",
                    f"{endpoint.address}:{endpoint.port}",
                ],
            )
            assert await run(args, stdout=out) == 1
            answer = json.loads(out.getvalue())["status_read"]
            assert not answer["answered"] and answer["missing_keys"] == [0x22]
            assert answer["tx_status"] == "ACK" and answer["service"] == "snowmelt"
            assert answer["reports"][0]["fields"]["pair0_water_detect_state"] == 2

    async def test_cli_io_directory_queries_exact_payload_without_a_block_address(
        self,
    ) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            first = await reader.readexactly(1)
            if first == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            request = raw_wire(bytes.fromhex("0003 00000000 1f600002 43a5"))
            response = serialize(
                Packet(
                    1,
                    bytes.fromhex(
                        "0003 22000000 5f58100e 43a5 e701 410042caff00 08 3412 e4",
                    )
                    + bytes(1),
                ),
            )
            for outgoing, incoming in (
                (management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")),
                (management(9, 0, b"\0"), management(9, 3, b"\0")),
                (request, raw_wire(bytes([2, 3, 0])) + response),
                (management(2, 0, bytes(2)), management(2, 3, bytes(2))),
            ):
                assert await reader.readexactly(len(outgoing)) == outgoing
                writer.write(incoming)

        async with listen(app) as endpoint, asyncio.timeout(5):
            for command in (
                [
                    "read-status",
                    "io-discovery",
                    "--raw",
                    "3",
                    "0x43",
                    "0xa5",
                    "--peer",
                    "0x81",
                    "0",
                ],
                [
                    "read-device",
                    "--raw",
                    "3",
                    "0x81",
                    "0",
                    "--io-endpoint",
                    "0x43",
                    "0xa5",
                ],
            ):
                out = StringIO()
                args = build_parser().parse_args(
                    [
                        *command,
                        "--json",
                        "--tcp",
                        f"{endpoint.address}:{endpoint.port}",
                    ],
                )
                assert await run(args, stdout=out) == 0
                rows = [json.loads(line) for line in out.getvalue().splitlines()]
                view = rows[0]["status_read"]["io_directory"]
                assert view["complete"] and view["endpoint"] == {
                    "subnet": 0x43,
                    "node": 0xA5,
                }
                (only,) = view["channels"]
                assert (only["channel_id"], only["io_value"], only["label_hex"]) == (
                    0xE7,
                    0x1234,
                    "410042caff00",
                )
                assert only["body"].endswith("e4")
                if command[0] == "read-device":
                    assert rows[1]["io_directory"] == {
                        "port": 3,
                        "subnet": 0x81,
                        "node": 0,
                        **view,
                    }

    async def test_cli_discovery_probes_quiet_subnet_and_preserves_ack_mask(
        self,
    ) -> None:
        request = bytes.fromhex("6d70000b 000016 ffffff7f 00000000")
        report = (
            bytes.fromhex("6e7161c8 00001f")
            + (101901).to_bytes(3, "little")
            + (1145).to_bytes(2, "little")
        )

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            if (first := await reader.readexactly(1)) == b"?":
                assert await reader.readexactly(5) == b"\r\nJ\r\n"
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(RAW_CAPABILITIES)
            for command, response in (
                (management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")),
                (management(9, 0, b"\x12"), management(9, 3, b"\x12")),
                (
                    raw_wire(b"\0\x04" + bytes(4) + request),
                    raw_wire(bytes.fromhex("000409000000") + request + b"\x05")
                    + raw_wire(b"\x02\x04\0")
                    + raw_wire(bytes.fromhex("00040a000000") + report + bytes(1)),
                ),
                (management(2, 0, bytes(2)), management(2, 3, bytes(2))),
            ):
                assert await reader.readexactly(len(command)) == command
                writer.write(response)
            for port in range(5):
                query = management(3, 1, bytes([port]))
                assert await reader.readexactly(len(query)) == query
                writer.write(management(3, 4, bytes([port]) + bytes(8)))

        async with listen(app) as endpoint, asyncio.timeout(5):
            stdout = StringIO()
            args = build_parser().parse_args(
                [
                    "discover",
                    "--raw",
                    "--probe-subnet",
                    "4:0x16",
                    "--ack-port",
                    "1",
                    "--ack-port",
                    "4",
                    "--duration",
                    "0.2",
                    "--tcp",
                    f"{endpoint.address}:{endpoint.port}",
                    "--json",
                ],
            )
            assert await run(args, stdout=stdout) == 0
            summary = json.loads(stdout.getvalue())
            assert summary["observed_nodes"] == [[4, 0x16, 7]]
            assert summary["devices"][0]["model"] == "481"
            assert summary["devices"][0]["reported_blocks"] == [0]
            assert summary["identity_probes"] == [
                {"port": 4, "subnet": 0x16, "tx_status": "ACK", "reason": None},
            ]

    async def test_vendor_opt_in_never_probes_rom(self) -> None:
        async def app(
            reader: asyncio.StreamReader,
            _writer: asyncio.StreamWriter,
        ) -> None:
            assert not await reader.read()

        async with (
            listen(app) as endpoint,
            open_gateway(endpoint, vendor=True) as client,
        ):
            assert isinstance(client, TekmarTn4Client)

    async def test_native_dump_requests_catalog_blocks_only_when_active(self) -> None:
        prefix = bytes.fromhex("00030a000000")
        identity = (
            bytes.fromhex("6e7161c8 00001f")
            + (101901).to_bytes(3, "little")
            + (1145).to_bytes(2, "little")
        )
        rx_identity, rx_other, rx_fault, rx_group = (
            raw_wire(prefix + body + bytes(1))
            for body in (
                identity,
                bytes.fromhex("6e7161c4 770001 13"),
                bytes.fromhex("7d7161c2 8fe1"),
                bytes.fromhex("60f161c3 0410ca"),
            )
        )
        result = raw_wire(bytes([2, 3, 0]))
        mode = management(2, 0, b"\x01\x01"), management(2, 3, b"\x01\x01")
        stop = management(2, 0, bytes(2)), management(2, 3, bytes(2))
        ack = management(9, 0, b"\x08"), management(9, 3, b"\x08")
        stats = [
            (management(3, 1, bytes([p])), management(3, 4, bytes([p]) + bytes(8)))
            for p in range(5)
        ]

        def request(block: int, mask: int) -> bytes:
            body = (
                bytes.fromhex("6d70000b")
                + bytes([block, 0, 0x16])
                + mask.to_bytes(4, "little")
                + bytes(4)
            )
            return raw_wire(bytes([0, 3]) + bytes(4) + body)

        async def simulate(*, passive: bool) -> list[dict[str, object]]:
            async def app(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
            ) -> None:
                if (first := await reader.readexactly(1)) == b"?":
                    assert await reader.readexactly(5) == b"\r\nJ\r\n"
                    assert not await reader.read()
                    return
                caps = management(1, 1)
                assert first + await reader.readexactly(len(caps) - 1) == caps
                writer.write(RAW_CAPABILITIES)
                steps = [
                    (management(7, 1), management(7, 4, bytes(28))),
                    (management(4, 1), management(4, 4, build_record("1" * 40))),
                    mode,
                    (ack[0], ack[1] + rx_identity + rx_other + rx_fault + rx_group),
                ]
                if not passive:
                    steps.append((request(0, (1 << 31) - 1), result))
                steps.extend([stop, *stats])
                if not passive:
                    steps.extend(
                        [
                            mode,
                            ack,
                            (request(0, 64), result + rx_identity),
                            (request(0x77, 64), result + rx_other),
                        ],
                    )
                    for query, report_hex in (
                        ("3f700000", "7ff161c2 1604"),
                        ("32700000", "72f161c2 2204"),
                        ("31700000", "71f161c5 2241040019"),
                        ("30700000", "70f161c1 02"),
                        ("01100000", "410161c3 000102"),
                        ("20000001 01", "600161c1 02"),
                    ):
                        steps.append(
                            (
                                raw_wire(
                                    bytes([0, 3]) + bytes(4) + bytes.fromhex(query),
                                ),
                                result
                                + raw_wire(
                                    prefix + bytes.fromhex(report_hex) + bytes(1),
                                ),
                            ),
                        )
                    steps.extend([stop, *stats])
                for command, response in steps:
                    assert await reader.readexactly(len(command)) == command
                    writer.write(response)

            async with listen(app) as endpoint, asyncio.timeout(4):
                args = build_parser().parse_args(
                    [
                        "dump",
                        "--raw",
                        "--ack-port",
                        "3",
                        "--duration",
                        "0.10",
                        "--block-timeout",
                        "0.2",
                        "--tcp",
                        f"{endpoint.address}:{endpoint.port}",
                        "--json",
                        *(["--passive", "--raw"] if passive else []),
                    ],
                )
                out = StringIO()
                assert await run(args, stdout=out) == 0
                faults = [
                    f
                    for line in out.getvalue().splitlines()
                    for f in json.loads(line).get("network_fault_reports", [])
                ]
                assert [(f["port"], f["node"], f["raw"]) for f in faults] == [
                    (3, 7, 0xE18F),
                ]
                windows = [
                    row["line_reports"]
                    for row in map(json.loads, out.getvalue().splitlines())
                    if "line_reports" in row
                ]
                assert len(windows) == (1 if passive else 2)
                (group,) = windows[0]
                assert (
                    group["group_id"],
                    group["actual_enable"],
                    group["extension_hex"],
                ) == (4, 1, "ca")
                if not passive:
                    assert {r["kind"] for r in windows[1]} == {
                        "outdoor",
                        "wwsd",
                        "zone_sync",
                        "clock",
                        "gateway_access",
                    }
                telemetry = [
                    json.loads(line)["status_read"]
                    for line in out.getvalue().splitlines()
                    if "status_read" in line
                ]
                assert len(telemetry) == (0 if passive else 6)
                assert all(
                    entry["answered"] and entry["reports"] for entry in telemetry
                )
                return [
                    json.loads(line)["block_read"]
                    for line in out.getvalue().splitlines()
                    if "block_read" in line
                ]

        assert not await simulate(passive=True)
        reads = await simulate(passive=False)
        assert [r["block"] for r in reads] == [0, 0x77]
        assert all(r["missing_nodes"] == [] and r["tx_status"] == "ACK" for r in reads)

    async def test_normal_setting_updates_return_device_readback(self) -> None:
        def packet(service: int, method: int, body: bytes) -> bytes:
            return serialize(Packet(6, struct.pack("<BI", service, method) + body))

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            mode = management(2, 0, bytes(2))
            assert await reader.readexactly(len(mode)) == mode
            writer.write(management(2, 3, bytes(2)))
            for method, request, actual in [
                (0x127, bytes.fromhex("010002"), bytes.fromhex("010001")),
                (0x13E, bytes.fromhex("0100074906"), bytes.fromhex("0100034606")),
                (0x13F, bytes.fromhex("01000762"), bytes.fromhex("01000360")),
                (0x147, bytes.fromhex("01000662"), bytes.fromhex("010006ff")),
                (0x14F, bytes.fromhex("01000762"), bytes.fromhex("01000260")),
                (0x157, bytes.fromhex("01000632"), bytes.fromhex("01000628")),
                (0x152, bytes.fromhex("010023"), bytes.fromhex("010020")),
                (0x151, bytes.fromhex("010032"), bytes.fromhex("0100ff")),
            ]:
                update = packet(0, method, request)
                assert await reader.readexactly(len(update)) == update
                writer.write(packet(2, method, request))
                writer.write(packet(3, method, b"\x02" + actual[1:]))
                writer.write(packet(3, method, actual))
                await writer.drain()
            await reader.read()

        async with (
            listen(app) as endpoint,
            endpoint.connect() as wire,
            BridgeClient(wire).normal(select_mode=True) as client,
        ):
            mode = await client.set_mode(1, 2, timeout=1)
            assert mode is not None and mode.require("mode") == 1
            target = await client.set_latest_setpoint_device(1, 0x649, timeout=1)
            assert target is not None and target.require("setback") == 3
            assert target.require("temp") == 0x646
            heat = await client.set_heat_setpoint(1, 98, timeout=1)
            assert (
                heat is not None
                and heat.require("setback") == 3
                and heat.require("setpoint") == 96
            )
            cool = await client.set_latest_cool_setpoint(
                1,
                98,
                setback=6,
                confirm=True,
                timeout=1,
            )
            assert cool is not None and cool.require("setpoint") == 255
            slab = await client.set_slab_setpoint(1, 98, timeout=1)
            assert slab is not None and slab.require("setpoint") == 96
            fan = await client.set_latest_fan_percent(1, 50, setback=6, timeout=1)
            assert fan is not None and fan.require("percent") == 40
            minimum = await client.set_humidity_min(1, 35, timeout=1)
            assert minimum is not None and minimum.require("percent") == 32
            maximum = await client.set_humidity_max(1, 50, timeout=1)
            assert maximum is not None and maximum.require("percent") == 255

    async def test_wrong_rom_id_fails_before_unlock(self) -> None:
        async def rom(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            await self.sync(reader, writer, part=123)
            assert not await reader.read()

        async with listen(rom) as endpoint:
            with self.assertRaises(ProtocolError):
                async with open_gateway(endpoint):
                    self.fail("wrong MCU accepted")

    async def test_retired_custom_wire_version_is_not_programmed(self) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            assert await reader.readexactly(6) == b"?\r\nJ\r\n"
            probe = management(1, 1)
            assert await reader.readexactly(len(probe)) == probe
            writer.write(management(1, 4, bytes([1, 0, 5, 7])))
            assert not await reader.read()

        async with listen(app) as endpoint:
            with self.assertRaisesRegex(
                ProtocolError,
                "unsupported custom bridge wire version 1",
            ):
                await install_firmware(endpoint)

    async def test_unsolicited_report_is_not_an_isp_banner(self) -> None:
        report = serialize(Packet(6, bytes.fromhex("023701000001000a06")))

        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            first = await reader.readexactly(1)
            if first == b"?":
                writer.write(report)
                assert not await reader.read()
                return
            caps = management(1, 1)
            assert first + await reader.readexactly(len(caps) - 1) == caps
            writer.write(report + RAW_CAPABILITIES)
            req = serialize(Packet(6, bytes.fromhex("013701000001000000")))
            assert await reader.readexactly(len(req)) == req
            writer.write(
                report + serialize(Packet(6, bytes.fromhex("043701000001000a06"))),
            )

        async with listen(app) as endpoint:
            stdout = StringIO()
            args = build_parser().parse_args(
                [
                    "request",
                    "CurrentTemperature",
                    "address=1",
                    "--tcp",
                    f"{endpoint.address}:{endpoint.port}",
                    "--baudrate",
                    "187500",
                    "--json",
                ],
            )
            assert await run(args, stdout=stdout) == 0
            assert json.loads(stdout.getvalue())["response"]["body"] == {
                "address": 1,
                "temp": 1546,
            }

    async def sync(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        part: int,
    ) -> None:
        assert await reader.readexactly(1) == b"?"
        writer.write(b"Synchronized\r\n")
        for expected, ack in (
            (b"Synchronized", b"OK"),
            (b"12000", b"OK"),
        ):
            assert await reader.readline() == expected + b"\r\n"
            writer.write(expected + b"\r\n" + ack + b"\r\n")
        assert await reader.readline() == b"J\r\n"
        writer.write(f"J\r\n0\r\n{part}\r\n".encode())

    async def app_revision(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        revision: str,
    ) -> None:
        assert await reader.readexactly(6) == b"?\r\nJ\r\n"
        await self.booted(reader, writer, revision)

    async def test_matching_build_skips_isp(self) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            await self.app_revision(reader, writer, "1" * 40)
            assert not await reader.read()

        async with listen(app) as endpoint:
            assert not await install_firmware(endpoint)

    async def test_coordinated_update_completes_only_after_verified_boot(self) -> None:
        self.enterContext(
            patch(
                "tekmar_tn4.bridge.new_session_id",
                return_value=int.from_bytes(b"abcdefgh", "little"),
            ),
        )
        self.enterContext(patch("tekmar_tn4._isp_io._PROBE_WINDOW", 0.05))
        image = FirmwareBundle.load(self.target).image
        installed = bytearray(image)
        installed[0x1100:0x1134] = build_record("a" * 40)
        for valid in (True, False):
            rom = ProgrammingRom(bytes(installed), image)

            async def gateway(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                *,
                rom: ProgrammingRom = rom,
                valid: bool = valid,
            ) -> None:
                if not rom.started:
                    assert await reader.readexactly(6) == b"?\r\nJ\r\n"
                    await self.booted(reader, writer, "a" * 40, coordinated=True)
                    acquire = management(27, 0, b"\x01abcdefgh")
                    assert await reader.readexactly(len(acquire)) == acquire
                    writer.write(management(27, 3, b"\x03ijklmnop"))
                    writer.write(management(27, 3, b"\x03abcdefgh"))
                    assert await reader.readexactly(len(acquire)) == acquire
                    writer.write(management(27, 3, b"\x01abcdefgh"))
                    await rom.serve(reader, writer)
                    return
                revision = ("1" if valid else "2") * 40
                await self.booted(reader, writer, revision, coordinated=True)
                if valid:
                    complete = management(27, 0, b"\x02abcdefgh")
                    assert await reader.readexactly(len(complete)) == complete
                    writer.write(management(27, 3, b"\x02abcdefgh"))
                assert not await reader.read()

            async with listen(gateway) as endpoint:
                if valid:
                    assert await install_firmware(endpoint)
                else:
                    with self.assertRaisesRegex(ProtocolError, "did not boot"):
                        await install_firmware(endpoint)
            assert rom.started

    async def test_expired_peer_does_not_authorize_takeover_or_rollback(self) -> None:
        self.enterContext(patch("tekmar_tn4._update_watch._QUIET_SECONDS", 0.05))
        self.enterContext(patch("tekmar_tn4._isp_io._PROBE_WINDOW", 0.05))
        for in_rom in (True, False):
            calls = 0

            async def gateway(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                *,
                in_rom: bool = in_rom,
            ) -> None:
                nonlocal calls
                calls += 1
                if calls == 1:
                    writer.write(management(27, 3, b"\x01abcdefgh"))
                elif in_rom:
                    await self.sync(reader, writer, part=0x0402FF23)
                else:
                    await self.app_revision(reader, writer, "a" * 40)
                assert await reader.read() == b""

            async with listen(gateway) as endpoint:
                with self.assertRaises(UpdateInProgressError):
                    await install_firmware(endpoint)
                assert endpoint.waiting_for_update
                if in_rom:
                    with self.assertRaisesRegex(ProtocolError, "exclusive recovery"):
                        await install_firmware(endpoint)
                else:
                    with self.assertRaises(PeerFirmwareError):
                        await install_firmware(endpoint)

    async def test_current_rom_image_is_read_and_booted_without_erasing(self) -> None:
        image = self.image_path.read_bytes()
        rom = ProgrammingRom(image, image)
        await self.run_install(rom, changed=False)
        assert rom.jobs == [(b"HASH", len(image))]
        assert not rom.erased and not rom.copied

    async def test_rom_auto_programs_and_verifies_boot(self) -> None:
        await self.check_auto_program(None)

    async def test_early_rom_selects_and_verifies_the_early_binary(self) -> None:
        self.target = FirmwareTarget.EARLY_482
        await self.check_auto_program(None)

    async def test_early_application_updates_with_its_own_binary(self) -> None:
        self.target = FirmwareTarget.EARLY_482
        await self.check_auto_program("f" * 40)

    async def test_485_management_image_upgrades_to_its_four_port_bridge(self) -> None:
        self.target = FirmwareTarget.GATEWAY_485
        await self.check_auto_program("f" * 40)

    async def test_485_rom_uses_only_its_matching_image(self) -> None:
        self.target = FirmwareTarget.GATEWAY_485
        await self.check_auto_program(None)

    async def test_wrong_active_port_count_never_enters_update_mode(self) -> None:
        async def app(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            assert await reader.readexactly(6) == b"?\r\nJ\r\n"
            caps = management(1, 1)
            assert await reader.readexactly(len(caps)) == caps
            writer.write(management(1, 4, bytes.fromhex("08000503")))
            info = management(4, 1)
            assert await reader.readexactly(len(info)) == info
            writer.write(management(4, 4, build_record("1" * 40, 485, 1)))
            assert not await reader.read()

        async with listen(app) as endpoint:
            with self.assertRaisesRegex(ProtocolError, "do not match"):
                await install_firmware(endpoint)

    async def test_changed_target_during_rom_handoff_never_unlocks(self) -> None:
        async def switched(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            await self.app_revision(reader, writer, "f" * 40)
            request = management(5, 0)
            assert await reader.readexactly(len(request)) == request
            writer.write(management(5, 3))
            await self.sync(reader, writer, part=0x0402FF23)
            assert await reader.readline() == b"R 256 52\r\n"
            await self.send_flash(reader, writer, build_record("f" * 40, profile=1))
            assert not await reader.read()

        async with listen(switched) as endpoint:
            with self.assertRaisesRegex(ProtocolError, "target mismatch"):
                await install_firmware(endpoint)

    async def test_explicit_rom_rewrite_preserves_current_recovery(self) -> None:
        image = self.image_path.read_bytes()
        rom = ProgrammingRom(image, image)
        await self.run_install(rom, rewrite=True)
        assert rom.erased == [(1, 1)]

    async def test_stock_migration_stages_and_commits_recovery_first(self) -> None:
        stock = bytes(range(256)) * 160
        for target in FirmwareTarget:
            self.target = target
            image = FirmwareBundle.load(target).image
            rom = ProgrammingRom(stock, image)
            catalog = {
                sha256(stock[256:308]).hexdigest(): (
                    target,
                    len(stock),
                    sha256(stock).hexdigest(),
                ),
            }
            with (
                self.subTest(target=target),
                patch.dict("tekmar_tn4._isp_identity._STOCK", catalog, clear=True),
            ):
                await self.run_install(rom)
                assert rom.erased == [(0, 0), (1, 1)]
                assert rom.copied[-2:] == [0, 4096]
                assert rom.jobs == [
                    (b"HASH", len(stock)),
                    (b"HASH", 4096),
                    (b"HASH", len(image)),
                ]

    async def test_migrate_a_sealed_single_image_without_revision_history(self) -> None:
        old = bytearray(100_000)
        old[256:308] = build_record("b" * 40)
        old.extend(b"TN4IMG01" + bytes(4))
        old.extend(sha256(old).digest())
        rom = ProgrammingRom(bytes(old), self.image_path.read_bytes())
        await self.run_install(rom, running="b" * 40)
        assert rom.erased == [(0, 0), (1, 1)]

    def old_recovery(self) -> ProgrammingRom:
        image = self.image_path.read_bytes()
        old = bytearray(image[:-44])
        old[0x300] ^= 1
        return ProgrammingRom(_sealed(old), image)

    async def test_outdated_recovery_updates_even_with_the_same_app_stamp(self) -> None:
        rom = self.old_recovery()
        await self.run_install(rom)
        assert rom.erased == [(0, 0), (1, 1)]
        assert rom.copied[-2:] == [0, 4096]

    async def test_interruption_before_vectors_can_finish_without_erasing_again(
        self,
    ) -> None:
        rom = self.old_recovery()
        rom.fail = "before vectors"
        async with listen(rom.serve) as endpoint:
            with self.assertRaises(ProtocolError):
                await provision_if_rom(endpoint)
        assert not rom.started and rom.erased == [(0, 0)]
        assert sum(struct.unpack_from("<8I", rom.flash)) & 0xFFFFFFFF
        resumed = ProgrammingRom(rom.flash, rom.expected)
        await self.run_install(resumed)
        assert resumed.erased == [(1, 1)] and resumed.copied == [0, 4096]

    async def test_unverified_staging_or_copy_never_advances_or_boots(self) -> None:
        for failure, erased in (
            ("staging", []),
            ("bad vectors", [(0, 0)]),
            ("bad application", [(0, 0), (1, 1)]),
        ):
            rom = self.old_recovery()
            rom.fail = failure
            async with listen(rom.serve) as endpoint:
                with self.subTest(failure=failure), self.assertRaises(ProtocolError):
                    await provision_if_rom(endpoint)
            assert rom.erased == erased and not rom.started
            if failure == "bad application":
                retry = ProgrammingRom(rom.flash, rom.expected)
                await self.run_install(retry)
                assert retry.erased == [(1, 1)]

    async def test_unverified_or_conflicting_board_records_never_erase(self) -> None:
        image = self.image_path.read_bytes()
        for address, change in (
            (0x300, b"X"),
            (0x100, struct.pack("<8sHH", b"TN4BOOT1", 482, 1)),
            (0x1100, build_record("1" * 40, 485, 1)),
            (4064, bytes(32)),
        ):
            damaged = bytearray(image)
            damaged[address : address + len(change)] = change
            rom = ProgrammingRom(bytes(damaged), image)
            async with listen(rom.serve) as endpoint:
                with self.subTest(address=address), self.assertRaises(ProtocolError):
                    await provision_if_rom(endpoint)
            assert not rom.erased and not rom.copied and not rom.started

    async def test_missing_application_reinstalls_from_recovery_record(self) -> None:
        image = self.image_path.read_bytes()
        rom = ProgrammingRom(image[:4096], image)
        await self.run_install(rom)
        assert rom.erased == [(1, 1)]

    async def test_app_vector_damage_repaired_despite_matching_custom_stamp(
        self,
    ) -> None:
        image = self.image_path.read_bytes()
        damaged = image[:4096] + bytes(64) + image[4160:]
        rom = ProgrammingRom(damaged, image)
        await self.run_install(rom)
        assert rom.erased == [(1, 1)]

    async def test_recovery_options_require_explicit_rom_entry(self) -> None:
        endpoint = GatewayEndpoint.tcp("127.0.0.1", 1)
        with self.assertRaisesRegex(ProtocolError, "--from-rom"):
            await install_firmware(endpoint, rewrite=True)
        with self.assertRaisesRegex(ProtocolError, "--from-rom"):
            await install_firmware(endpoint, confirm_target=self.target)

    async def test_full_flash_window_and_first_oversize_byte(self) -> None:
        # Distinct page contents detect a misplaced copy within the large sector.
        image = bytearray(b"".join(bytes([n]) * 4096 for n in range(64)))
        header = self.image_path.read_bytes()
        image[: len(header)] = header
        self.image_path.write_bytes(_sealed(image[:-44]))
        await self.check_auto_program(None)
        self.image_path.write_bytes(image + b"\x00")
        with self.assertRaisesRegex(ProtocolError, "invalid bundled flash image"):
            FirmwareBundle.load(self.target)

    async def test_different_build_auto_programs_and_verifies_boot(self) -> None:
        await self.check_auto_program("f" * 40)

    async def test_unversioned_build_auto_programs_and_verifies_boot(self) -> None:
        await self.check_auto_program("unversioned")

    async def run_install(
        self,
        rom: ProgrammingRom,
        *,
        running: str | None = None,
        rewrite: bool = False,
        changed: bool = True,
    ) -> None:
        async def gateway(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            if rom.started:
                await self.booted(reader, writer, "1" * 40)
                return
            if running is not None:
                await self.app_revision(reader, writer, running)
                request = management(5, 0)
                assert await reader.readexactly(len(request)) == request
                writer.write(management(5, 3))
            await rom.serve(reader, writer)

        async with listen(gateway) as endpoint:
            if rewrite or not changed:
                assert (
                    await install_firmware(
                        endpoint,
                        from_rom=True,
                        rewrite=rewrite,
                    )
                    == changed
                )
            else:
                async with open_gateway(
                    endpoint,
                    auto_update=running is not None,
                ) as client:
                    assert isinstance(client, BridgeClient)
        assert rom.started

    async def check_auto_program(self, running: str | None) -> None:
        image = FirmwareBundle.load(self.target).image
        installed = bytearray(image)
        installed[0x1100:0x1134] = build_record(running or "f" * 40, *self.target.value)
        rom = ProgrammingRom(bytes(installed), image)
        await self.run_install(rom, running=running)
        assert len(rom.erased) == 1 and rom.erased[0][0] == 1
        assert min(rom.copied) == 4096

    async def send_flash(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        data: bytes,
    ) -> None:
        writer.write(b"R 256 52\r\n0\r\n")
        for i in range(0, len(data), 45):
            writer.write(binascii.b2a_uu(data[i : i + 45]).rstrip(b"\n") + b"\r\n")
        writer.write(f"{sum(data)}\r\n".encode())
        assert await reader.readline() == b"OK\r\n"
        writer.write(b"OK\r\n")

    async def test_wrong_target_same_revision_never_hands_off_or_unlocks(self) -> None:
        for model, profile in ((485, 2), (482, 99)):
            record = build_record("1" * 40, model, profile)
            assert FirmwareInfo.decode(record).target == (model, profile)

            async def app(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                response: bytes = record,
            ) -> None:
                assert await reader.readexactly(6) == b"?\r\nJ\r\n"
                caps = management(1, 1)
                assert await reader.readexactly(len(caps)) == caps
                writer.write(RAW_CAPABILITIES)
                build = management(4, 1)
                assert await reader.readexactly(len(build)) == build
                writer.write(management(4, 4, response))
                assert not await reader.read()

            async def rom(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                response: bytes = record,
            ) -> None:
                await self.sync(reader, writer, part=0x0402FF23)
                assert await reader.readline() == b"R 256 52\r\n"
                await self.send_flash(reader, writer, response)
                assert not await reader.read()

            for handler in (app, rom):
                async with listen(handler) as endpoint:
                    with self.assertRaisesRegex(
                        ProtocolError,
                        "unsupported firmware target",
                    ):
                        await install_firmware(
                            endpoint,
                            from_rom=handler is rom,
                            rewrite=handler is rom,
                        )
