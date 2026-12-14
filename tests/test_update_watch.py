"""Other clients must stand down even across a transparent TCP reconnect."""

from __future__ import annotations

import asyncio
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from tekmar_tn4 import (
    BridgeClient,
    ConnectionClosedError,
    UpdateInProgressError,
)
from tekmar_tn4._update_watch import UpdateWatch
from tekmar_tn4.protocol.packet import Packet

from .test_bridge import listen, management
from .test_client_presence import Relay, roster

_OWNER = int.from_bytes(b"abcdefgh", "little")
_GRANT = management(27, 3, b"\x01abcdefgh")
_DONE = management(27, 3, b"\x02abcdefgh")
_UNRELATED = management(27, 3, b"\x02ijklmnop")
_CAPS = management(1, 4, bytes.fromhex("080005bffe3f"))


class UpdateWatchTests(IsolatedAsyncioTestCase):
    async def test_fragmented_echo_keeps_extending_the_quiet_deadline(self) -> None:
        reader = asyncio.StreamReader()
        watch = UpdateWatch()
        with patch("tekmar_tn4._update_watch._QUIET_SECONDS", 0.2):
            watch.begin(_OWNER)
            original = watch.deadline
            assert original is not None
            async with asyncio.TaskGroup() as tasks, asyncio.timeout(2):
                waiting = tasks.create_task(watch.wait(reader))
                for fragment in [b"W", b" ", b"10737", b"\r", b"\n", b"0"]:
                    await asyncio.sleep(0.06)
                    self.assertFalse(waiting.done())
                    reader.feed_data(fragment)
                self.assertGreater(asyncio.get_running_loop().time(), original)
                await waiting
        self.assertIsNone(watch.deadline)
        self.assertTrue(watch.following)

    async def test_normal_traffic_does_not_require_a_completion_forever(self) -> None:
        reader = asyncio.StreamReader()
        watch = UpdateWatch()
        with patch("tekmar_tn4._update_watch._QUIET_SECONDS", 0.12):
            watch.begin(_OWNER)
            async with asyncio.TaskGroup() as tasks, asyncio.timeout(1):
                waiting = tasks.create_task(watch.wait(reader))
                for _ in range(6):
                    reader.feed_data(_CAPS[:4])
                    await asyncio.sleep(0.02)
                    reader.feed_data(_CAPS[4:])
                    await asyncio.sleep(0.02)
                self.assertTrue(waiting.done())
        self.assertTrue(watch.following)

    async def test_completion_requires_valid_checksum_service_and_current_id(
        self,
    ) -> None:
        watch = UpdateWatch()
        watch.begin(_OWNER)
        invalid = bytearray(_DONE)
        invalid[10] ^= 1
        reader = asyncio.StreamReader()
        reader.feed_data(_UNRELATED + invalid + management(27, 0, b"\x02abcdefgh"))
        reader.feed_data(management(27, 3, b"\x01ijklmnop") + _DONE)
        reader.feed_eof()
        with self.assertRaises(ConnectionClosedError):
            await watch.wait(reader)
        self.assertEqual(watch.owner, int.from_bytes(b"ijklmnop", "little"))
        self.assertIsNotNone(watch.deadline)
        reader = asyncio.StreamReader()
        reader.feed_data(_UNRELATED[4:])
        reader.feed_eof()
        await watch.wait(reader, b"0\r\n" + _UNRELATED[:4])
        self.assertIsNone(watch.deadline)

    async def test_existing_reader_resumes_only_on_the_winning_completion(self) -> None:
        relay = Relay()
        async with listen(relay.serve) as endpoint:
            client = BridgeClient.reconnecting_normal(endpoint)
            async with client:
                await roster(client, 1)
                relay.broadcast(_GRANT + b"Synchronized\r\n" + _UNRELATED)
                await roster(client, 0)
                self.assertTrue(endpoint.waiting_for_update)
                grant = await client.read_message(timeout=1)
                assert grant is not None
                self.assertEqual(grant.method_id, 0x544BF01B)
                relay.broadcast(b"0\r\n" + _DONE)
                with self.assertRaises(UpdateInProgressError):
                    await client.read_message(timeout=1)
                self.assertFalse(endpoint.waiting_for_update)
            self.assertEqual([b[0] for b in relay.sent], [1])

    async def test_cancellation_and_reconnect_keep_the_link_quiet(self) -> None:
        relay = Relay()
        async with listen(relay.serve) as endpoint:
            client = BridgeClient.reconnecting_normal(endpoint)
            async with client:
                (peer,) = await roster(client, 1)
                relay.broadcast(_GRANT + b"W 1073745920 32\r\n")
                await roster(client, 0)
                self.assertTrue(endpoint.waiting_for_update)
                with self.assertRaises(UpdateInProgressError):
                    await client.write_packet(Packet(6, bytes.fromhex("0101f04b54")))
            self.assertTrue(endpoint.waiting_for_update)
            async with asyncio.TaskGroup() as tasks, asyncio.timeout(3):
                opening = tasks.create_task(client.open())
                try:
                    await asyncio.sleep(0.05)
                    relay.broadcast(b"OK\r\n" + _UNRELATED)
                    await asyncio.sleep(0.05)
                    self.assertTrue(endpoint.waiting_for_update)
                    self.assertFalse(opening.done())
                    self.assertEqual([b[0] for b in relay.sent], [1])
                    relay.broadcast(_DONE)
                    await opening
                    (new_peer,) = await roster(client, 1)
                    self.assertNotEqual(peer.session_id, new_peer.session_id)
                    self.assertFalse(endpoint.waiting_for_update)
                finally:
                    await client.close()

    async def test_other_grant_wins_install_race_without_a_rom_probe(self) -> None:
        async def gateway(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            request = management(1, 1)
            self.assertEqual(await reader.readexactly(len(request)), request)
            writer.write(_CAPS)
            attempt = management(27, 0, b"\x01ijklmnop")
            self.assertEqual(await reader.readexactly(len(attempt)), attempt)
            writer.write(_GRANT + b"Synchronized\r\n")
            self.assertEqual(await reader.read(), b"")

        with patch(
            "tekmar_tn4.bridge.new_session_id",
            return_value=int.from_bytes(b"ijklmnop", "little"),
        ):
            async with listen(gateway) as endpoint, endpoint.connect() as wire:
                bridge = BridgeClient(wire)
                await bridge.identify()
                with self.assertRaises(UpdateInProgressError):
                    await bridge.acquire_update()
                self.assertTrue(endpoint.waiting_for_update)

    async def test_grant_split_after_an_unrelated_packet_prevents_identification(
        self,
    ) -> None:
        async def gateway(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            writer.write(_CAPS + _GRANT[:6])
            await asyncio.sleep(0.02)
            writer.write(_GRANT[6:])
            self.assertEqual(await reader.read(), b"")

        async with listen(gateway) as endpoint, endpoint.connect() as wire:
            with self.assertRaises(UpdateInProgressError):
                await BridgeClient(wire).identify()
            self.assertTrue(endpoint.waiting_for_update)
