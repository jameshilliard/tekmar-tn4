"""Documented LPC2146 ROM ISP commands shared by inspection and programming."""

from __future__ import annotations

import asyncio
import binascii
from typing import TYPE_CHECKING

from ._update_watch import manual_handoff, update_notice
from .exceptions import ConnectionClosedError, ProtocolError, UpdateInProgressError
from .protocol.bridge import UpdatePhase
from .protocol.tpck import SOF, TpckParser

if TYPE_CHECKING:
    from ._wire import Wire

PART = 0x0402FF23
SRAM = 0x40001000
_CLOCK = b"12000"
_UU_BIAS = 32
_UU_MAX_CHAR = 96
_UU_LINE = 45
_UU_BLOCK = _UU_LINE * 20
_PROBE_WINDOW = 0.4
_LISTEN_BYTES = 256


class _ApplicationReplyError(Exception):
    """A TPCK start byte interrupted the tentative ROM exchange."""


async def _send_line(wire: Wire, data: bytes) -> None:
    """Pace each transfer by its exact ROM echo, never by an estimated delay."""
    await wire.write(data + b"\r\n")
    async with asyncio.timeout(5):
        if await wire.line() != data:
            msg = "ISP echo mismatch; stopping transfer"
            raise ProtocolError(msg)


async def command(wire: Wire, text: str) -> None:
    await _send_line(wire, text.encode("ascii"))
    await wire.expect(b"0")


async def synchronize(wire: Wire) -> None:
    await wire.write(b"?")
    await wire.expect(b"Synchronized")
    await finish_sync(wire)


async def finish_sync(wire: Wire) -> None:
    for text in (b"Synchronized", _CLOCK):
        await _send_line(wire, text)
        await wire.expect(b"OK")
    await command(wire, "J")
    await wire.expect(str(PART).encode())


async def _probe_line(wire: Wire) -> bytes | None:
    """Read a short ROM identification line, declining unsolicited binary traffic."""
    buf = bytearray()
    while len(buf) <= len(b"Synchronized\r"):
        byte = await wire.reader.read(1)
        if not byte:
            msg = "gateway disconnected during identification"
            raise ConnectionClosedError(msg)
        if byte[0] == SOF:
            raise _ApplicationReplyError
        if byte == b"\n":
            return bytes(buf[:-1]) if buf.endswith(b"\r") else None
        if byte != b"\r" and not byte.isalnum() and byte != b"?":
            return None
        buf.extend(byte)
    return None


async def listen_before_probe(wire: Wire, *, initial: bytes = b"") -> bool:
    """Avoid probing through another host's ROM transfer on a shared UART."""
    wire.listened = True
    data = bytearray()
    parser = TpckParser(strict_checksum=False)
    try:
        async with asyncio.timeout(_PROBE_WINDOW):
            while True:
                chunk = initial or await wire.reader.read(_LISTEN_BYTES)
                initial = b""
                if not chunk:
                    msg = "gateway disconnected during identification"
                    raise ConnectionClosedError(msg)
                data.extend(chunk)
                # A grant can be fragmented or share a read with a trace.
                packets = parser.feed_many(chunk)
                for packet in packets:
                    notice = update_notice(packet)
                    if notice and notice.phase is UpdatePhase.ACQUIRE:
                        wire.updates.begin(notice.owner)
                    elif manual_handoff(packet):
                        wire.updates.begin(None)
                    else:
                        continue
                    msg = "another client is entering ROM ISP"
                    raise UpdateInProgressError(msg)
                if not parser.in_frame:
                    if packets:
                        return True
                    if b"\n" in data or len(data) >= _LISTEN_BYTES:
                        break
    except TimeoutError:
        if not data:
            return False
        if parser.in_frame:
            msg = "incomplete gateway frame during identification"
            raise ConnectionClosedError(msg) from None
    if not data.isascii() or any(c not in b"\r\n" and c < ord(" ") for c in data):
        return True
    wire.updates.begin(None)
    msg = "unsolicited ISP traffic; wait for the active programmer to finish"
    raise UpdateInProgressError(msg)


async def rom_ready(wire: Wire) -> bool:
    """Identify a fresh or synchronized ROM without unlocking it."""
    if await listen_before_probe(wire):
        return False
    try:
        return await _probe_rom(wire)
    except _ApplicationReplyError:
        # A grant may arrive after either probe. Finish the packet outside
        # the ROM reply timer so its timeout cannot trigger another write.
        await listen_before_probe(wire, initial=bytes([SOF]))
        return False


async def _probe_rom(wire: Wire) -> bool:
    await wire.write(b"?")
    try:
        async with asyncio.timeout(_PROBE_WINDOW):
            banner = await _probe_line(wire)
    except TimeoutError:
        pass
    else:
        if banner == b"Synchronized":
            await finish_sync(wire)
            return True
        if banner not in {b"?", b""}:
            return False

    # Terminate the probe byte in an already synchronized command parser.
    # '?' is not an ISP command; J is the read-only part identification.
    await wire.write(b"\r\nJ\r\n")
    try:
        async with asyncio.timeout(_PROBE_WINDOW):
            row = await _probe_line(wire)
    except TimeoutError:
        return False
    if row is None:
        return False
    async with asyncio.timeout(2):
        for _ in range(5):
            if row == b"0":
                break
            if row not in {b"", b"?", b"1", b"J"}:
                return False
            row = await _probe_line(wire)
            if row is None:
                return False
        else:
            msg = "no ISP part identification status"
            raise ProtocolError(msg)
        await wire.expect(str(PART).encode())
        await wire.write(b"A 1\r\n")
        reply = await wire.line()
        if reply == b"A 1":
            reply = await wire.line()
        if reply != b"0":
            msg = "cannot establish echo-on ISP session"
            raise ProtocolError(msg)
        await command(wire, "J")
        await wire.expect(str(PART).encode())
    return True


async def read_memory(wire: Wire, address: int, size: int) -> bytes:
    """Read aligned data, acknowledging only complete checksum-verified blocks."""
    result = bytearray()
    for offset in range(0, size, _UU_BLOCK):
        count = min(size - offset, _UU_BLOCK)
        block = bytearray()
        async with asyncio.timeout(5):
            await command(wire, f"R {address + offset} {count}")
            while len(block) < count:
                line = await wire.line()
                n = min(count - len(block), _UU_LINE)
                groups = (n + 2) // 3
                if (
                    len(line) != 1 + 4 * groups
                    or line[0] != _UU_BIAS + n
                    or any(not _UU_BIAS <= b <= _UU_MAX_CHAR for b in line[1:])
                ):
                    msg = "invalid ISP read data"
                    raise ProtocolError(msg)
                # The LPC may populate the padding bytes in the last quartet.
                block.extend(
                    binascii.a2b_uu(bytes([_UU_BIAS + 3 * groups]) + line[1:])[:n],
                )
            await wire.expect(str(sum(block)).encode("ascii"))
            await _send_line(wire, b"OK")
        result.extend(block)
    return bytes(result)


async def write_ram(wire: Wire, address: int, page: bytes) -> None:
    await command(wire, f"W {address} {len(page)}")
    for start in range(0, len(page), _UU_BLOCK):
        block = page[start : start + _UU_BLOCK]
        for offset in range(0, len(block), _UU_LINE):
            line = binascii.b2a_uu(block[offset : offset + _UU_LINE], backtick=True)
            await _send_line(wire, line.rstrip(b"\n"))
        await _send_line(wire, str(sum(block)).encode())
        await wire.expect(b"OK")
