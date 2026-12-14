"""A ROM line is an echo, not a substitute for successful completion."""

from __future__ import annotations

import asyncio
import binascii
from typing import TYPE_CHECKING
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, call

from tekmar_tn4 import ConnectionClosedError, ProtocolError, UpdateInProgressError
from tekmar_tn4._isp_io import PART, command, read_memory, rom_ready, write_ram
from tekmar_tn4._wire import Wire

from .test_bridge import listen

if TYPE_CHECKING:
    from asyncio import StreamReader, StreamWriter


class EchoTests(IsolatedAsyncioTestCase):
    async def test_active_transfer_is_never_probed(self) -> None:
        for data in (b"W 1073745920 4096\r\n", b"OK\r\n", b"0\r\n", b"R 2"):
            wire = AsyncMock(spec=Wire)
            wire.reader = asyncio.StreamReader()
            wire.reader.feed_data(data)
            with self.assertRaisesRegex(UpdateInProgressError, "unsolicited ISP"):
                await rom_ready(wire)
            wire.write.assert_not_awaited()

    async def test_active_application_needs_no_rom_probe(self) -> None:
        wire = AsyncMock(spec=Wire)
        wire.reader = asyncio.StreamReader()
        wire.reader.feed_data(b"tail\x35\xca\x00\x06\x06\x35")
        self.assertFalse(await rom_ready(wire))
        wire.write.assert_not_awaited()

    async def test_partial_application_reply_never_invites_a_probe(self) -> None:
        wire = AsyncMock(spec=Wire)
        wire.reader = asyncio.StreamReader()
        wire.reader.feed_data(b"tail\x35\xca")
        with self.assertRaises(ConnectionClosedError):
            await rom_ready(wire)
        wire.write.assert_not_awaited()

    async def test_idle_synchronized_session_requires_echo(self) -> None:
        for echo in (True, False):

            async def idle(
                reader: StreamReader,
                writer: StreamWriter,
                *,
                enabled: bool = echo,
            ) -> None:
                self.assertEqual(await reader.readexactly(6), b"?\r\nJ\r\n")
                writer.write(b"?\r\n1\r\nJ\r\n" if enabled else b"1\r\n")
                writer.write(f"0\r\n{PART}\r\n".encode())
                self.assertEqual(await reader.readline(), b"A 1\r\n")
                writer.write(b"A 1\r\n0\r\n" if enabled else b"0\r\n")
                self.assertEqual(await reader.readline(), b"J\r\n")
                writer.write(f"J\r\n0\r\n{PART}\r\n".encode())
                self.assertFalse(await reader.read())

            async with listen(idle) as endpoint, endpoint.connect() as wire:
                self.assertTrue(await rom_ready(wire))

    async def test_success_cannot_replace_echo(self) -> None:
        wire = AsyncMock(spec=Wire)
        wire.line.return_value = b"0"
        with self.assertRaisesRegex(ProtocolError, "echo mismatch"):
            await command(wire, "J")
        wire.write.assert_awaited_once_with(b"J\r\n")
        wire.expect.assert_not_awaited()

    async def test_corrupt_upload_echo_stops_before_next_line(self) -> None:
        wire = AsyncMock(spec=Wire)
        wire.line.side_effect = [b"W 32 64", b"different"]
        data = bytes(range(64))
        with self.assertRaisesRegex(ProtocolError, "echo mismatch"):
            await write_ram(wire, 32, data)
        first = binascii.b2a_uu(data[:45], backtick=True)[:-1]
        self.assertEqual(
            wire.write.await_args_list,
            [call(b"W 32 64\r\n"), call(first + b"\r\n")],
        )
        wire.expect.assert_awaited_once_with(b"0")

    async def test_checksum_and_read_ack_are_echoed_too(self) -> None:
        wire = AsyncMock(spec=Wire)
        data = bytes(range(4))
        uu = binascii.b2a_uu(data, backtick=True)[:-1]
        wire.line.side_effect = [b"W 32 4", uu, b"OK"]
        with self.assertRaisesRegex(ProtocolError, "echo mismatch"):
            await write_ram(wire, 32, data)
        wire.expect.assert_awaited_once_with(b"0")
        wire.reset_mock()
        wire.line.side_effect = [b"R 32 4", uu, b"0"]
        with self.assertRaisesRegex(ProtocolError, "echo mismatch"):
            await read_memory(wire, 32, 4)
        self.assertEqual(wire.expect.await_args_list, [call(b"0"), call(b"6")])
