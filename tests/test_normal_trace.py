import asyncio
import json
import struct
import unittest
from io import StringIO

from tekmar_tn4 import (
    BridgeManagement,
    ConnectionClosedError,
    GatewayTraceGap,
    NormalTrace,
    NormalTraceState,
    ProtocolError,
    RxFlag,
    Stock485Record,
    TekmarTn4Client,
    Tn4Frame,
    TraceOrigin,
    TracePacket,
    TraceRx,
    TraceTx,
    TrpcPacket,
)
from tekmar_tn4.cli import build_parser, run
from tekmar_tn4.protocol.packet import Packet
from tekmar_tn4.protocol.tpck import serialize
from tekmar_tn4.raw import (
    CaptureGap,
    FailureReason,
    InvalidCapture,
    InvalidReason,
    decode_raw_packet,
)

from .test_bridge import listen, management
from .test_management import Script


class NormalTraceTests(unittest.IsolatedAsyncioTestCase):
    def test_invalid_trailer_evidence_shared_by_normal_and_raw(self) -> None:
        for code, ack, position in (
            ("40", False, 0),
            ("49", True, 1),
            ("47", False, 7),
        ):
            data = bytes.fromhex(f"04 01 02000000 {code} 3800 89180000d28e2f")
            sample = TracePacket(1, outbound=False, packet=Packet(0xD0, data)).decoded
            assert isinstance(sample, InvalidCapture)
            assert sample == decode_raw_packet(Packet(1, data))
            assert sample.reason is InvalidReason.BAD_END
            assert sample.trailer_fields == {
                "trailer_position": position,
                "trailer_field": f"EOF bit {position}" if position else "ACK delimiter",
                "ack_sampled": ack,
            }
            assert sample.bits == data[9:]
        for generic in (4, 0x50):
            sample = InvalidCapture.from_detail(0, 0, bytes([generic, 1, 0, 0x80]))
            assert sample and sample.reason == generic and not sample.trailer_fields

    def test_decode_independent_wire_vectors_without_losing_unknown_bytes(self) -> None:
        def decode(
            data: str,
        ) -> (
            TraceRx
            | TraceTx
            | Stock485Record
            | InvalidCapture
            | GatewayTraceGap
            | TrpcPacket
            | None
        ):
            return TracePacket(
                42,
                outbound=False,
                packet=Packet(0xD0, bytes.fromhex(data)),
            ).decoded

        capture = "00 02 01000000 76f00608 00032b0a06000000 03"
        rx = decode(capture)
        assert isinstance(rx, TraceRx) and rx.flags == RxFlag.ACK | RxFlag.EARLY_START
        assert rx.frame.port == 2 and rx.frame.timestamp_ms == 1
        assert rx.frame.message_id == 0x36F
        stock = TracePacket(
            42,
            outbound=False,
            packet=Packet(1, bytes.fromhex("00 09 34120000 7f700000")),
        ).decoded
        assert isinstance(stock, Stock485Record)
        assert (stock.bus_mask, stock.ports, stock.timestamp_ds) == (9, (0, 3), 0x1234)
        assert stock.message.message_id == 0x3F7
        assert Stock485Record.decode(bytes.fromhex("00 01 00000000 7f700001")) is None
        raw = decode_raw_packet(Packet(1, bytes.fromhex(capture)))
        assert isinstance(raw, Tn4Frame)
        assert raw == rx.frame and raw.rx_flags == rx.flags
        base = decode_raw_packet(Packet(1, bytes.fromhex(capture)[:-1]))
        assert isinstance(base, Tn4Frame) and base == raw and base.rx_flags is None
        tx = decode("01 00 ffffffff 6d700007 03000000008000 03 02")
        assert isinstance(tx, TraceTx) and tx.origin is TraceOrigin.PROBE
        unknown = decode("01 00 ffffffff 6d700007 03000000008000 ff 02")
        assert isinstance(unknown, TraceTx) and unknown.origin is TraceOrigin.UNKNOWN
        assert tx.failure is FailureReason.ARBITRATION_LOST
        assert tx.frame.message_id == 0x2D7 and tx.frame.timestamp_ms == 0xFFFFFFFF
        ack = decode("01 00 00000000 61f00002 0c01 01 00")
        assert isinstance(ack, TraceTx) and ack.failure is None
        invalid = "04 03 02000000 02 0900 8080"
        assert decode(invalid) == decode_raw_packet(Packet(1, bytes.fromhex(invalid)))
        assert decode(invalid) == InvalidCapture(
            3,
            2,
            InvalidReason.CRC,
            9,
            bytes.fromhex("8080"),
        )
        assert decode("05 15 ffffffff") == GatewayTraceGap((1 << 32) - 1, 0x15)
        for data in (
            "00",
            "00 05 00000000 76f00600 00",
            capture[:-3],
            capture + " 00",
            "00 02 01000000 03 76f00608 00032b0a06000000",  # Retired prefix flags.
            "ff 00 00000000",
            "04 03 02000000 02 0900 80",
            "04 03 02000000 02 0900 8081",
            "05 00 01000000",
            "05 20 01000000",
            "05 11 01000000",
            "05 01 00000000",
            "05 01 010000",
            "05 01 0100000000",
            "01 02 00000000 12300004 00 00",
        ):
            assert decode(data) is None

    async def test_bounded_observer_drains_before_disconnect(self) -> None:
        trace = NormalTrace(1)
        sample = Packet(6, bytes.fromhex("0207010000 0000"))
        trace.record(sample, outbound=False)
        trace.record(sample, outbound=True)
        trace.finish(ConnectionError("wire lost"))
        assert await anext(trace) == CaptureGap(1) and trace.host_drops == 1
        row = await anext(trace)
        assert isinstance(row, TracePacket) and row.outbound and row.packet == sample
        with self.assertRaisesRegex(ConnectionError, "wire lost"):
            await anext(trace)

    async def test_refuses_stock_old_and_raw_without_changing_modes(self) -> None:
        for caps, reason in (
            ("0400000000", "Normal trace requires"),
            ("0401f04b5408000503", "Normal trace requires"),
            ("0401f04b5408010507", "Normal trace requires"),
            ("0401f04b5403000507", "unsupported custom bridge wire version"),
            ("0401f04b5405000507", "unsupported custom bridge wire version"),
            ("0401f04b5401000507", "unsupported custom bridge wire version"),
        ):
            script = Script(("0101f04b54", caps))
            async with TekmarTn4Client(script) as client:
                with self.assertRaisesRegex(ProtocolError, reason):
                    async with BridgeManagement(client).trace():
                        self.fail("unexpected trace")
            assert not script.rows

    async def test_owned_scope_restores_previous_mask_on_cancellation(self) -> None:
        state = "040bf04b5402" + "00" * 20
        script = Script(
            ("0101f04b54", "0401f04b5408000507"),
            ("010bf04b54", state),
            ("000bf04b5411", "030bf04b5411"),
            ("000bf04b5402", "030bf04b5402"),
            ("010bf04b54", state),
        )
        ready = asyncio.Event()
        async with TekmarTn4Client(script) as client:
            management = BridgeManagement(client)

            async def debugger() -> None:
                async with management.trace([0, 4]):
                    ready.set()
                    await asyncio.Event().wait()

            task = asyncio.create_task(debugger())
            async with asyncio.timeout(1):
                await ready.wait()
            with self.assertRaisesRegex(ProtocolError, "already owns"):
                async with management.trace([0]):
                    self.fail("overlap admitted")
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        assert not script.rows

    async def test_four_port_default_and_absent_port_do_not_touch_other_lines(
        self,
    ) -> None:
        caps = ("0101f04b54", "0401f04b5408000407")
        empty = "040bf04b5400" + "00" * 20
        script = Script(
            caps,
            caps,
            ("010bf04b54", empty),
            ("000bf04b540f", "030bf04b540f"),
            ("000bf04b5400", "030bf04b5400"),
            ("010bf04b54", empty),
        )
        async with TekmarTn4Client(script) as client:
            manager = BridgeManagement(client)
            with self.assertRaisesRegex(ValueError, "does not exist"):
                async with manager.trace([4]):
                    self.fail("accepted absent bus")
            async with manager.trace():
                pass
        assert not script.rows

    async def test_inspect_and_stop_orphaned_trace_without_switching_modes(
        self,
    ) -> None:
        high = 1 << 31
        counters = struct.pack("<5I", 4, 0, high, 0, 8).hex()
        caps = ("0101f04b54", "0401f04b5408000507")
        script = Script(
            caps,
            ("010bf04b54", "040bf04b5411" + counters),
            caps,
            ("000bf04b5400", "030bf04b5400"),
            ("010bf04b54", "040bf04b5400" + counters),
        )
        async with TekmarTn4Client(script) as client:
            manager = BridgeManagement(client)
            assert await manager.trace_state() == NormalTraceState(
                17,
                (4, 0, high, 0, 8),
            )
            assert await manager.stop_trace() == NormalTraceState(0, (4, 0, high, 0, 8))
        assert not script.rows

    async def test_wide_trace_delta_is_not_truncated_or_wrapped_on_reset(self) -> None:
        high = 1 << 30
        for last in (9, high * 2):
            script = Script(
                ("0101f04b54", "0401f04b5408000507"),
                (
                    "010bf04b54",
                    "040bf04b5400" + struct.pack("<5I", high, 0, 0, 0, 0).hex(),
                ),
                ("000bf04b5401", "030bf04b5401"),
                ("000bf04b5400", "030bf04b5400"),
                (
                    "010bf04b54",
                    "040bf04b5400" + struct.pack("<5I", last, 0, 0, 0, 0).hex(),
                ),
            )
            async with TekmarTn4Client(script) as client:
                manager = BridgeManagement(client)
                if last < high:
                    with self.assertRaisesRegex(ProtocolError, "decreased"):
                        async with manager.trace([0]):
                            pass
                else:
                    async with manager.trace([0]) as trace:
                        pass
                    assert trace.gateway_drops == (high, 0, 0, 0, 0)
            assert not script.rows

    async def test_firmware_rejects_wrong_width_trace_counters(self) -> None:
        script = Script(
            ("0101f04b54", "0401f04b5408000507"),
            ("010bf04b54", "040bf04b54" + "00" * 41),
        )
        async with TekmarTn4Client(script) as client:
            with self.assertRaisesRegex(ProtocolError, "diagnostic length"):
                await BridgeManagement(client).trace_state()

    async def test_reconnect_does_not_restore_a_mask_to_the_new_gateway(self) -> None:
        script = Script(
            ("0101f04b54", "0401f04b5408000507"),
            ("010bf04b54", "040bf04b54" + "00" * 21),
            ("000bf04b5401", "030bf04b5401"),
        )
        async with TekmarTn4Client(script) as client:
            with self.assertRaises(ConnectionClosedError):
                async with BridgeManagement(client).trace([0]):
                    await client.close()
                    await client.open()
        assert not script.rows

    async def test_cli_trace_shares_normal_replies_and_drains_both_directions(
        self,
    ) -> None:
        for request in (False, True):

            async def app(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                *,
                requesting: bool = request,
            ) -> None:
                first = await reader.readexactly(1)
                if first == b"?":
                    assert await reader.readexactly(5) == b"\r\nJ\r\n"
                    assert not await reader.read()
                    return
                caps = management(1, 1)
                assert first + await reader.readexactly(len(caps) - 1) == caps
                caps_reply = management(1, 4, bytes.fromhex("080005070040"))
                writer.write(caps_reply)
                before = bytes(1) + struct.pack("<5I", 0, 0, 0x7FFFFFFF, 0, 0)
                after = bytes([5]) + struct.pack("<5I", 0, 0, 0x80000001, 0, 0)
                rx = serialize(
                    Packet(
                        0xD0,
                        bytes.fromhex("00 02 07000000 76f00608 00032b0a06000000 01"),
                    ),
                )
                tx = serialize(
                    Packet(
                        0xD0,
                        bytes.fromhex("01 02 08000000 6d700007 03000000008000 03 00"),
                    ),
                )
                report = serialize(Packet(6, bytes.fromhex("023f010000 0100002b")))
                other = serialize(
                    Packet(
                        0xD0,
                        bytes.fromhex("00 00 07000000 76f00608 00032b0a06000000 01"),
                    ),
                )
                steps = [
                    (caps, caps_reply),
                    (management(11, 1), management(11, 4, before)),
                    (
                        management(11, 0, b"\x84"),
                        management(11, 3, b"\x81")
                        + management(11, 3, b"\x84")
                        + other
                        + rx
                        + report,
                    ),
                ]
                if requesting:
                    steps.append(
                        (
                            serialize(Packet(6, bytes.fromhex("013f010000 01000700"))),
                            serialize(Packet(6, bytes.fromhex("043f010000 0100072b"))),
                        ),
                    )
                steps.append((management(11, 1), tx + management(11, 4, after)))
                for expected, reply in steps:
                    assert await reader.readexactly(len(expected)) == expected
                    writer.write(reply)
                await reader.read()

            async with listen(app) as endpoint, asyncio.timeout(4):
                args = build_parser().parse_args(
                    [
                        *(
                            [
                                "request",
                                "HeatSetpoint",
                                "address=1",
                                "setback=7",
                                "--trace-port",
                                "2",
                            ]
                            if request
                            else ["trace-normal", "--port", "2", "--duration", "0.03"]
                        ),
                        "--tcp",
                        f"{endpoint.address}:{endpoint.port}",
                        "--json",
                    ],
                )
                output = StringIO()
                assert await run(args, stdout=output) == 0
            rows = [json.loads(line) for line in output.getvalue().splitlines()]
            assert rows[-1] == {
                "trace_drops": {"gateway_by_port": [0, 0, 2, 0, 0], "host": 0},
            }
            native = [r for r in rows if r.get("layer") == "tn4"]
            assert [(r["direction"], r["message_id"]) for r in native] == [
                ("rx", 0x36F),
                ("tx", 0x2D7),
            ]
            assert (
                native[0]["ack"]
                and native[1]["origin"] == "probe"
                and native[1]["outcome"] == "ack"
            )
            sides = [
                r["direction"]
                for r in rows
                if r.get("layer") == "trpc" and r["method"] == "HeatSetpoint"
            ]
            assert sides == (
                ["host_rx", "host_tx", "host_rx"] if request else ["host_rx"]
            )
