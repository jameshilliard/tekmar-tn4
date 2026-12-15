"""The bridge echoes tRPC reports, never another application's requests."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from tekmar_tn4 import (
    BridgeClient,
    BridgeManagement,
    ClientRole,
    ConnectionClosedError,
    ErrorSource,
    SubscriptionConflictError,
    Subscriptions,
    TrpcMethod,
    TrpcPacket,
    TrpcService,
)
from tekmar_tn4.client_presence import ClientPresence
from tekmar_tn4.protocol.bridge import Announcement
from tekmar_tn4.protocol.tpck import TpckParser

from .test_bridge import listen, management

if TYPE_CHECKING:
    from tekmar_tn4 import LinkClient, TekmarTn4Client


class Relay:
    def __init__(self) -> None:
        self.listeners: set[asyncio.StreamWriter] = set()
        self.sent: list[bytes] = []
        self.echo = True
        self.controls: list[bytes] = []
        self.control_seen = asyncio.Event()

    def broadcast(self, frame: bytes) -> None:
        for listener in self.listeners:
            listener.write(frame)

    async def serve(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.listeners.add(writer)
        parser = TpckParser(strict_checksum=True)
        try:
            while data := await reader.read(256):
                for byte in data:
                    if (packet := parser.feed(byte)) is None:
                        continue
                    if packet.data == bytes.fromhex("0101f04b54"):
                        self.broadcast(management(1, 4, bytes.fromhex("080005bffeff")))
                    elif packet.data == bytes.fromhex("011cf04b54"):
                        self.broadcast(management(28, 4, bytes.fromhex("1f1f3f")))
                    elif packet.data.startswith(bytes.fromhex("001af04b54")):
                        self.sent.append(packet.data[5:])
                        if self.echo:
                            self.broadcast(management(26, 2, packet.data[5:]))
                    else:
                        self.controls.append(packet.data)
                        self.control_seen.set()
                        self.broadcast(management(packet.data[1], 3, packet.data[5:]))
        finally:
            self.listeners.remove(writer)


async def roster(client: TekmarTn4Client, n: int) -> tuple[LinkClient, ...]:
    assert client.clients is not None
    async with asyncio.timeout(2):
        async for peers in client.clients.updates():
            if len(peers) == n:
                return peers
    raise AssertionError


class ClientPresenceTests(IsolatedAsyncioTestCase):
    async def test_query_renews_union_and_releases_only_this_scope(self) -> None:
        relay = Relay()
        async with (
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as first,
            BridgeClient.reconnecting_normal(endpoint) as second,
        ):
            owner, other = first.clients, second.clients
            assert owner and other
            await roster(second, 2)
            reading = Subscriptions(reporting=True, presence=True, trace_mask=1)
            errors = Subscriptions(trace_mask=3, error_mask=33)
            async with owner.require(reading):
                async with owner.require(errors):
                    peers = await other.query()
                    self.assertEqual(
                        next(p for p in peers if not p.local).wants,
                        reading | errors,
                    )
                    active = await BridgeManagement(second).subscriptions()
                    self.assertEqual(other.requested, reading | errors)
                    self.assertEqual(active.encode(), bytes.fromhex("1f1f3f"))
                self.assertEqual(owner.wants, reading)
            self.assertEqual(owner.wants, Subscriptions())
            self.assertEqual((await roster(first, 2))[-1].wants, Subscriptions())

    async def test_query_prevents_conflicting_updates(self) -> None:
        relay = Relay()
        async with (
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as first,
            BridgeClient.reconnecting_normal(endpoint) as second,
        ):
            assert first.clients and second.clients
            manager = BridgeManagement(second)
            needs = Subscriptions(
                reporting=True,
                setbacks=True,
                block_cache=True,
                status_cache=True,
                presence=True,
                trace_mask=1,
                error_mask=2,
            )
            async with first.clients.require(needs):
                await roster(second, 2)
                sending = asyncio.Event()
                for stop in (
                    manager.stop_trace,
                    lambda: second.write_packet(
                        TrpcPacket.from_bytes(
                            bytes.fromhex("000f01000000"),
                        ).to_packet(),
                        on_sending=sending.set,
                    ),
                    lambda: manager.error_reporting.set_sources([ErrorSource.PORT_0]),
                    lambda: manager.block_cache.set_reporting(enabled=False),
                    lambda: manager.status_cache.set_reporting(enabled=False),
                    lambda: second.write_message(
                        TrpcPacket.from_bytes(bytes.fromhex("0018f04b5400")),
                    ),
                    lambda: second.set_reporting_state(enabled=False),
                    lambda: second.write_message(
                        TrpcPacket(
                            TrpcService.UPDATE,
                            TrpcMethod.SETBACK_ENABLE,
                            {"enable": 0},
                        ),
                    ),
                ):
                    with self.assertRaises(SubscriptionConflictError):
                        await stop()
                self.assertFalse(relay.controls)
                self.assertFalse(sending.is_set())
                self.assertEqual(second.clients.requested, needs)
                await manager.error_reporting.set_sources([ErrorSource.PORT_1])
            await manager.status_cache.set_reporting(enabled=False)
            self.assertEqual(
                relay.controls,
                [bytes.fromhex("000cf04b5402"), bytes.fromhex("0019f04b5400")],
            )

    async def test_unconfirmed_query_and_late_peer_keep_streams_enabled(self) -> None:
        relay = Relay()
        async with (
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as client,
        ):
            await roster(client, 1)
            assert client.clients
            relay.echo = False
            with (
                patch("tekmar_tn4.client_presence._ECHO_TIMEOUT", 0.05),
                self.assertRaises(TimeoutError),
            ):
                await BridgeManagement(client).status_cache.set_reporting(enabled=False)
            relay.echo = True
            stop = TrpcPacket.from_bytes(bytes.fromhex("0019f04b5400"))
            await client.clients.prepare(stop)
            client.clients.record(b"\x02\x01abcdefgh\x04\0\0v")
            with self.assertRaises(SubscriptionConflictError):
                client.clients.check_write(stop)
            self.assertFalse(relay.controls)

    async def test_downstream_reports_last_only_for_the_owning_scope(self) -> None:
        relay = Relay()
        async with (
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as client,
        ):
            owner = client.clients
            assert owner
            async with owner.report_scope():
                await owner.set_reports(setbacks=True)
                async with owner.report_scope():
                    await owner.set_reports(reporting=True)
                    with self.assertRaises(SubscriptionConflictError):
                        await client.write_message(
                            TrpcPacket.from_bytes(bytes.fromhex("006f01000000")),
                        )
                    self.assertTrue(owner.wants.reporting)
                self.assertEqual(owner.wants, Subscriptions(setbacks=True))
            self.assertEqual(owner.wants, Subscriptions())
            self.assertFalse(relay.controls)

    async def test_busy_reader_answers_a_new_peers_stop_query(self) -> None:
        relay = Relay()
        async with (
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as first,
        ):
            assert first.clients
            async with first.clients.require(Subscriptions(status_cache=True)):
                # The relay leaves this stock read unanswered until cancelled.
                read = asyncio.create_task(
                    first.request_response(TrpcMethod.PROTOCOL_VERSION, timeout=None),
                )
                try:
                    async with asyncio.timeout(3):
                        await relay.control_seen.wait()
                        async with BridgeClient.reconnecting_normal(endpoint) as second:
                            manager = BridgeManagement(second)
                            with self.assertRaises(SubscriptionConflictError):
                                await manager.status_cache.set_reporting(enabled=False)
                            self.assertFalse(read.done())
                            self.assertEqual(len(relay.controls), 1)
                finally:
                    read.cancel()
                    await asyncio.gather(read, return_exceptions=True)

    async def test_failed_heartbeat_recovers_without_reopening(self) -> None:
        clients = ClientPresence(ClientRole.PYTHON)
        sent = 0
        recovered = asyncio.Event()

        async def send(packet: TrpcPacket) -> None:
            nonlocal sent
            sent += 1
            if sent == 2:  # first heartbeat after the initial Join
                msg = "temporary backpressure"
                raise OSError(msg)
            clients.record(packet.extra)
            if sent > 2:
                recovered.set()

        with patch("tekmar_tn4.client_presence._HEARTBEAT", 0.01):
            await clients.start(send)
            try:
                async with asyncio.timeout(1):
                    await recovered.wait()
            finally:
                await clients.stop()

    async def test_raw_entry_does_not_interrupt_normal_consumer(self) -> None:
        relay = Relay()
        async with (
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as client,
            endpoint.connect() as wire,
        ):
            bridge = BridgeClient(wire)
            await bridge.identify()
            assert client.clients
            async with client.clients.require(Subscriptions(presence=True)):
                with self.assertRaises(SubscriptionConflictError):
                    async with bridge.stream():
                        self.fail("Raw mode selected")
            self.assertFalse(relay.controls)

    async def test_raw_takeover_ends_normal_session_until_a_fresh_join(self) -> None:
        relay = Relay()
        async with (
            asyncio.timeout(6),
            listen(relay.serve) as endpoint,
            BridgeClient.reconnecting_normal(endpoint) as client,
        ):
            (original,) = await roster(client, 1)
            assert client.clients
            async with endpoint.connect() as wire:
                bridge = BridgeClient(wire)
                await bridge.identify()
                pending = asyncio.create_task(
                    client.request_response(TrpcMethod.PROTOCOL_VERSION, timeout=None),
                )
                await relay.control_seen.wait()
                async with bridge.stream(diagnostics=False):
                    with self.assertRaisesRegex(ConnectionClosedError, "Raw"):
                        await pending
                    self.assertFalse(client.is_open)
                    self.assertFalse(client.clients.snapshot())
            await client.open()
            (current,) = await roster(client, 1)
            self.assertTrue(client.is_open)
            self.assertNotEqual(current.session_id, original.session_id)
            await client.clients.query()
            self.assertEqual(relay.controls.count(relay.controls[0]), 1)

    async def test_second_client_discovers_first_without_a_reply_loop(self) -> None:
        relay = Relay()
        async with listen(relay.serve) as endpoint:
            first = BridgeClient.reconnecting_normal(
                endpoint,
                role=ClientRole.DASHBOARD,
            )
            async with first:
                (original,) = await roster(first, 1)
                self.assertTrue(original.local)
                async with endpoint.connect() as wire:
                    bridge = BridgeClient(wire)
                    await bridge.identify()
                    async with bridge.normal(select_mode=False) as second:
                        own, peer = await roster(second, 2)
                        self.assertTrue(own.local)
                        self.assertEqual(own.role, ClientRole.PYTHON)
                        self.assertFalse(peer.local)
                        self.assertEqual(peer.session_id, original.session_id)
                        self.assertEqual(peer.role, ClientRole.DASHBOARD)
                        self.assertTrue(peer.version)
                        self.assertEqual(
                            {p.session_id for p in await roster(first, 2)},
                            {peer.session_id, own.session_id},
                        )
                        self.assertEqual(first.session.pending_request_count, 0)
                        caps = await first.read_message(timeout=1)
                        assert caps is not None
                        self.assertEqual(caps.method_id, 0x544BF001)
                        self.assertIsNone(await first.read_message(timeout=0.3))
                        self.assertEqual([b[0] for b in relay.sent], [1, 1, 2])
                    await roster(first, 1)
                self.assertEqual([b[0] for b in relay.sent], [1, 1, 2, 3])
            async with first:
                (current,) = await roster(first, 1)
                self.assertNotEqual(original.session_id, current.session_id)

    async def test_simultaneous_sessions_and_expiry(self) -> None:
        relay = Relay()
        async with listen(relay.serve) as endpoint:
            clients = [BridgeClient.reconnecting_normal(endpoint) for _ in range(3)]
            try:
                await asyncio.gather(*(c.open() for c in clients))
                for client in clients:
                    rows = await roster(client, 3)
                    self.assertEqual(sum(peer.local for peer in rows), 1)
                relay.broadcast(management(26, 2, b"\x02\x04abcdefgh\0\0\x002.1"))
                await roster(clients[0], 4)
                # Miss the foreign client's departure. Its heartbeat is absent.
                with patch("tekmar_tn4.client_presence._MAX_AGE", 0):
                    await roster(clients[0], 0)
            finally:
                await asyncio.gather(*(c.close() for c in clients))

    async def test_handoff_stops_announcements_and_suppresses_departure(self) -> None:
        relay = Relay()
        async with listen(relay.serve) as endpoint:
            async with BridgeClient.reconnecting_normal(endpoint) as client:
                await roster(client, 1)
                relay.broadcast(management(5, 3))
                await roster(client, 0)
            self.assertEqual([b[0] for b in relay.sent], [1])

    async def test_heartbeat_repairs_a_missed_join(self) -> None:
        relay = Relay()
        with patch("tekmar_tn4.client_presence._HEARTBEAT", 0.05):
            async with (
                listen(relay.serve) as endpoint,
                BridgeClient.reconnecting_normal(endpoint) as client,
            ):
                (host,) = await roster(client, 1)
                self.assertIsNotNone(client.clients)
                assert client.clients is not None
                async with asyncio.timeout(2):
                    async for rows in client.clients.updates():
                        if rows and rows[0].last_seen > host.last_seen:
                            break
                self.assertEqual(relay.sent[1], b"\x02" + relay.sent[0][1:])

    def test_wire_validation(self) -> None:
        for data in [
            bytes(16),
            b"\x04\x01abcdefgh1",
            b"\x01\x01abcdefgh",
            b"\x02\x01abcdefgh1 ",
            b"\x01\x01abcdefgh\xff",
            b"\x01" * 33,
        ]:
            self.assertIsNone(Announcement.decode(data))
        for bad in (
            "0000",
            "000000000000",
            "200000",
            "002000",
            "000040",
        ):
            self.assertIsNone(Subscriptions.decode(bytes.fromhex(bad)))
        self.assertIsNone(Announcement.decode(b"\x03\x01abcdefgh\x01\0\0v"))
        example = b"\x01\xffabcdefgh\x04\x07\x211.0"
        decoded = Announcement.decode(example)
        assert decoded is not None
        self.assertEqual(decoded.encode(), example)
