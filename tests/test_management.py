import unittest
from collections import deque
from unittest.mock import patch

from tekmar_tn4 import (
    BridgeCapabilities,
    BridgeFeature,
    BridgeManagement,
    BridgeMode,
    ErrorSource,
    LinkServiceTiming,
    NullTransport,
    PortTransmitTiming,
    ProtocolError,
    TekmarTn4Client,
    Tn4Path,
    TransmitTimingMiss,
)
from tekmar_tn4.protocol.packet import TYPE_TRPC, Packet
from tekmar_tn4.raw import NativePortBusyError

from .test_bridge import build_record


class Script(NullTransport):
    def __init__(self, *rows: tuple[str, str]) -> None:
        super().__init__()
        self.rows = deque(rows)

    async def write_packet(self, packet: Packet) -> None:
        request, replies = self.rows.popleft()
        assert packet == Packet(TYPE_TRPC, bytes.fromhex(request))
        for reply in replies.split():
            self.queue_packet(Packet(TYPE_TRPC, bytes.fromhex(reply)))


class ManagementTest(unittest.IsolatedAsyncioTestCase):
    async def test_shared_alert_inputs_ignore_another_channels_reply(self) -> None:
        script = Script(
            ("0104f04b54", "0404f04b54" + build_record(model=485, profile=1).hex()),
            ("010010000000", "04001000000101 04001000000000"),
            ("010010000001", "04001000000001 040010000001ff"),
            ("010010000002", "04001000000100 04001000000201"),
        )
        async with TekmarTn4Client(script, shared_gateway=True) as client:
            readings = await BridgeManagement(client).read_alert_inputs()
            assert [reading.active for reading in readings] == [False, None, True]

    async def test_operation_ports_require_a_single_valid_mask_byte(self) -> None:
        script = Script(
            ("011df04b54", "041df04b5411"),
            ("011df04b54", "041df04b5400"),
            ("011df04b54", "041df04b5420"),
            ("011df04b54", "041df04b54"),
            ("011df04b54", "041df04b540001"),
            ("011df04b54", "0400000000"),
        )
        async with TekmarTn4Client(script) as client:
            manager = BridgeManagement(client)
            assert await manager.active_operation_ports() == {0, 4}
            assert not await manager.active_operation_ports()
            while script.rows:
                with self.assertRaises(ProtocolError):
                    await manager.active_operation_ports()

    async def test_shared_diagnostics_require_both_shape_and_selector(self) -> None:
        directory = "040ef04b54000101000a000000"
        port = "040ef04b5400" + "00" * 28
        link = "0414f04b54000200000f00000012000000feffffff"
        timing = "0414f04b540440000000000000000000000000000000"
        other = "0414f04b5403900200008002000071020000ffffffff"
        script = Script(
            ("0114f04b5404", f"{link} {other} {timing}"),
            ("0114f04b54", f"{timing} {link}"),
            ("010ef04b5400", f"{directory} {port}"),
            ("010ef04b54", f"{port} {directory}"),
            ("010ef04b540000", f"{port} 040ef04b540000011203" + "00" * 16),
            ("010ef04b54", directory),
        )
        async with TekmarTn4Client(script, shared_gateway=True) as client:
            manager = BridgeManagement(client)
            assert await manager.port_transmit_timing(4) == PortTransmitTiming(
                4,
                64,
                None,
            )
            assert await manager.link_service_timing() == LinkServiceTiming(
                512,
                15,
                18,
                0xFFFFFFFE,
            )
            assert (await manager.traffic.port(0)).port == 0
            assert [r.path async for r in manager.traffic.devices()] == [
                Tn4Path(1, 0x12, 3),
            ]
        assert not script.rows

    async def test_cache_walk_ignores_other_hosts_directory_and_cursor_replies(
        self,
    ) -> None:
        script = Script(
            (
                "0117f04b54010000",
                "0417f04b5400 0417f04b54012b00 0417f04b54010000",
            ),
        )
        async with TekmarTn4Client(script) as client:
            assert [r async for r in BridgeManagement(client).block_cache.rows()] == []
        assert not script.rows

    def test_field_ports_and_gateway_error_source_follow_the_board(self) -> None:
        for count in (4, 5):
            caps = BridgeCapabilities.from_payload(bytes((8, 0, count, 7)))
            assert caps.field_ports == range(count)
            assert {int(s) for s in caps.error_sources} == {
                *range(count),
                int(ErrorSource.GATEWAY),
            }
        recovery = BridgeCapabilities.from_payload(bytes.fromhex("08000002"))
        assert not recovery.field_ports
        for invalid in ("08000003", "08010002", "08000603"):
            with self.assertRaises(ProtocolError):
                BridgeCapabilities.from_payload(bytes.fromhex(invalid))

    async def test_read_timing_in_either_mode_without_sending_on_tn4(self) -> None:
        for mode in BridgeMode:
            with self.subTest(mode=mode):
                script = Script(
                    ("0101f04b54", f"0401f04b5408{mode:02x}050040"),
                    ("0114f04b54", "0414f04b54000200000f00000012000000feffffff"),
                    (
                        "0114f04b5403",
                        "0414f04b5403900200008002000071020000ffffffff",
                    ),
                    (
                        "0114f04b5404",
                        "0414f04b540440000000000000000000000000000000",
                    ),
                )
                async with TekmarTn4Client(script) as client:
                    manager = BridgeManagement(client)
                    assert await manager.capabilities() == BridgeCapabilities(
                        8,
                        mode,
                        5,
                        BridgeFeature.LINK_TIMING,
                    )
                    assert await manager.link_service_timing() == LinkServiceTiming(
                        512,
                        15,
                        18,
                        0xFFFFFFFE,
                    )
                    assert await manager.port_transmit_timing(3) == PortTransmitTiming(
                        3,
                        656,
                        TransmitTimingMiss(640, 625, 0xFFFFFFFF),
                    )
                    assert await manager.port_transmit_timing(4) == PortTransmitTiming(
                        4,
                        64,
                        None,
                    )
                assert not script.rows

    async def test_link_timing_rejects_unavailable_or_inconsistent_data(self) -> None:
        script = Script(
            ("0114f04b54", "0400000000"),
            ("0114f04b54", "0414f04b54010203"),
            ("0114f04b5401", "0414f04b540000000000000000000000000000000000"),
            ("0114f04b5401", "0414f04b540101000000000000000000000001000000"),
        )
        async with TekmarTn4Client(script) as client:
            manager = BridgeManagement(client)
            with self.assertRaisesRegex(ValueError, "invalid tN4 port"):
                await manager.port_transmit_timing(5)
            with self.assertRaisesRegex(
                ProtocolError,
                "does not implement link timing",
            ):
                await manager.link_service_timing()
            with self.assertRaisesRegex(ProtocolError, "invalid diagnostic length"):
                await manager.link_service_timing()
            for _ in range(2):
                with self.assertRaisesRegex(
                    ProtocolError,
                    "invalid port transmit timing",
                ):
                    await manager.port_transmit_timing(1)
        assert not script.rows

    async def test_normal_identity_never_sets_or_changes_mode(self) -> None:
        target = Tn4Path(2, 0x42, 31)
        request = "010df04b5402421f"
        script = Script(
            (request, "040df04b5402421f"),
            (request, "0406f04b540df04b540102421f"),
            (request, "040df04b5402421e 040df04b5402421f"),
        )
        async with TekmarTn4Client(script) as client:
            manager = BridgeManagement(client)
            with self.assertRaises(ValueError):
                await manager.request_identity(Tn4Path(2, 0x42, 0))
            await manager.request_identity(target)
            with self.assertRaisesRegex(NativePortBusyError, "busy"):
                await manager.request_identity(target)
            await manager.request_identity(target)
        assert not script.rows

    async def test_timeout_is_not_stock_identification(self) -> None:
        async with TekmarTn4Client(Script()) as client:
            with patch.object(client.session, "request_response", return_value=None):
                with self.assertRaises(TimeoutError):
                    await BridgeManagement(client).enter_update_mode()

    async def test_identify_revision_then_enter_isp(self) -> None:
        caps = ("0101f04b54", "0401f04b5408000502")
        revision = "a" * 40
        script = Script(
            caps,
            (
                "0104f04b54",
                "0404f04b5454454b4d41524657e2010200" + revision.encode().hex(),
            ),
            caps,
            ("0005f04b54", "0305f04b54"),
        )
        async with TekmarTn4Client(script) as client:
            management = BridgeManagement(client)
            assert await management.capabilities() == BridgeCapabilities(
                8,
                BridgeMode.NORMAL,
                5,
                BridgeFeature.ROM_UPDATE,
            )
            assert await management.build_revision() == revision
            await management.enter_update_mode()
        assert not script.rows

    async def test_stock_and_unknown_wire_version_never_enter_isp(self) -> None:
        for response in (
            "0400000000",
            "0401f04b5401000502",
            "0401f04b54ff000502",
            "0401f04b5408000500",
        ):
            script = Script(("0101f04b54", response))
            async with TekmarTn4Client(script) as client:
                with self.assertRaises(ProtocolError):
                    await BridgeManagement(client).enter_update_mode()
            assert not script.rows

    async def test_capability_probe_and_busy_result_are_correlated(self) -> None:
        script = Script(
            ("0101f04b54", "0400000000"),
            ("0101f04b54", "0300000000 0401f04b5408000502"),
            ("0005f04b54", "0306f04b5404f04b5401 0306f04b5405f04b5401"),
        )
        async with TekmarTn4Client(script) as client:
            management = BridgeManagement(client)
            assert await management.capabilities() is None
            with self.assertRaisesRegex(ProtocolError, "busy"):
                await management.enter_update_mode()
        assert not script.rows
