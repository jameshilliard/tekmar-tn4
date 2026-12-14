"""In-memory LPC2146 ISP peer for inspection and interrupted install tests."""

from __future__ import annotations

import binascii
import struct
from hashlib import sha256
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import asyncio

FLASH_SIZE = 256 * 1024
TEST_CODE = b"synthetic inspector " * 4
_JOB = struct.Struct("<4sI16s4sI16s32s64s")


class ReadOnlyRom:
    """Allow only inspection traffic; reject any attempt to run, copy or erase flash."""

    def __init__(self) -> None:
        self.flash = bytes(range(256)) * 1024
        self.memory: dict[int, bytes] = {}
        self.jobs: list[tuple[bytes, int]] = []
        self.flash_reads: list[tuple[int, int]] = []
        self.part = 0x0402FF23
        self.fail = ""

    async def _sync(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        assert await reader.readexactly(1) == b"?"
        writer.write(b"Synchronized\r\n")
        for cmd, status in (
            (b"Synchronized", b"OK"),
            (b"12000", b"OK"),
        ):
            assert await reader.readline() == cmd + b"\r\n"
            writer.write(cmd + b"\r\n" + status + b"\r\n")
        assert await reader.readline() == b"J\r\n"
        part = self.part + (1 if self.jobs and self.fail == "handoff" else 0)
        writer.write(f"J\r\n0\r\n{part}\r\n".encode())

    def _read(self, address: int, size: int) -> bytes:
        if address < FLASH_SIZE:
            assert 64 <= address < address + size <= FLASH_SIZE
            self.flash_reads.append((address, size))
            if address == 0x1FC and self.fail == "protected":
                return bytes.fromhex("78563412")
            data = self.flash[address : address + size]
            if address == 64 and self.fail == "bad download":
                return bytes([data[0] ^ 1]) + data[1:]
            return data
        for base, buf in self.memory.items():
            if base <= address and address + size <= base + len(buf):
                if base == 0x40001000 and self.fail == "bad upload":
                    return bytes(size)
                return buf[address - base : address - base + size]
        msg = f"out-of-range SRAM read {address:#x}"
        raise AssertionError(msg)

    def _execute(self) -> None:
        assert self.memory[0x40001000] == TEST_CODE
        op, n, nonce, *fields = _JOB.unpack(self.memory[0x40004000])
        assert not any(any(f) if isinstance(f, bytes) else f for f in fields)
        assert (op == b"HASH" and 64 <= n <= FLASH_SIZE) or (
            op == b"DUMP" and n == FLASH_SIZE
        )
        self.jobs.append((op, n))
        self.memory[0x40004000] = _JOB.pack(
            op,
            n,
            nonce,
            b"DONE",
            n,
            bytes(16) if self.fail == "nonce" else nonce,
            sha256(self.flash[:n]).digest(),
            self.flash[:64] if op == b"DUMP" else b"",
        )

    def _allow_upload(self, address: int, size: int) -> bool:
        return (address, size) in {
            (0x40001000, len(TEST_CODE)),
            (0x40004000, _JOB.size),
        }

    def _flash_command(self, row: bytes) -> int:
        msg = f"unexpected ISP command {row!r}"
        raise AssertionError(msg)

    async def serve(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        await self._sync(reader, writer)
        unlocked = False
        while row := await reader.readline():
            writer.write(row)
            op, *params = row.split()
            if op == b"R":
                address, n = map(int, params)
                if address == 0x1FC and self.fail == "denied":
                    writer.write(b"19\r\n")
                    continue
                assert 0 < n <= 900
                data = self._read(address, n)
                writer.write(b"0\r\n")
                for i in range(0, n, 45):
                    writer.write(
                        binascii.b2a_uu(data[i : i + 45]).rstrip(b"\n") + b"\r\n",
                    )
                writer.write(f"{sum(data)}\r\n".encode())
                assert await reader.readline() == b"OK\r\n"
                writer.write(b"OK\r\n")
            elif op == b"W":
                address, n = map(int, params)
                assert self._allow_upload(address, n)
                writer.write(b"0\r\n")
                buf = bytearray()
                while len(buf) < n:
                    block = bytearray()
                    length = min(900, n - len(buf))
                    while len(block) < length:
                        line = await reader.readline()
                        writer.write(line)
                        block.extend(binascii.a2b_uu(line))
                    assert len(block) == length
                    assert await reader.readline() == f"{sum(block)}\r\n".encode()
                    writer.write(f"{sum(block)}\r\nOK\r\n".encode())
                    buf.extend(block)
                self.memory[address] = bytes(buf)
            elif row == b"U 23130\r\n":
                assert set(self.memory) == {0x40001000, 0x40004000}
                unlocked = True
                writer.write(b"0\r\n")
            elif row == b"G 1073745920 A\r\n" and unlocked:
                self._execute()
                unlocked = False
                writer.write(b"0\r\n")
                if self.fail == "slow":
                    # A probe arriving while the MCU is hashing is lost.
                    assert await reader.readexactly(1) == b"?"
                await self._sync(reader, writer)
            else:
                assert unlocked
                writer.write(f"{self._flash_command(row)}\r\n".encode())


_SECTORS = (*range(0, 0x8000, 0x1000), *range(0x8000, FLASH_SIZE + 1, 0x8000))
_RAM = 0x40001000


class ProgrammingRom(ReadOnlyRom):
    """Execute and check prepare/erase/copy/compare on synthetic flash."""

    def __init__(self, installed: bytes, expected: bytes) -> None:
        super().__init__()
        self.flash = installed.ljust(FLASH_SIZE, b"\xff")
        self.expected = expected
        self.erased: list[tuple[int, int]] = []
        self.copied: list[int] = []
        self.started = False
        self.prepared: tuple[int, int] | None = None
        self.pending: tuple[int, int, int] | None = None

    def _allow_upload(self, address: int, size: int) -> bool:
        return super()._allow_upload(address, size) or (
            address == _RAM and size in {256, 4096}
        )

    def _read(self, address: int, size: int) -> bytes:
        if address == _RAM and self.fail == "staging" and size == 900:
            return bytes(size)
        return super()._read(address, size)

    def _copy(self, dest: int, source: int, size: int) -> int:
        assert self.prepared is not None
        sector, last = self.prepared
        assert sector == last and _SECTORS[sector] <= dest
        assert dest + size <= _SECTORS[sector + 1]
        assert size in {256, 512, 1024, 4096} and not dest % 256
        assert self.flash[dest : dest + size] == b"\xff" * size
        if dest < 4096:
            assert self.flash[:256] == b"\xff" * 256
            if dest == 0:
                assert size == 256 and self.flash[256:4096] == self.expected[256:4096]
                if self.fail == "before vectors":
                    return 9
        data = self._read(source, size)
        assert data == self.expected[dest : dest + size].ljust(size, b"\xff")
        self.flash = self.flash[:dest] + data + self.flash[dest + size :]
        if dest == 0 and self.fail == "bad vectors":
            self.flash = bytes(64) + self.flash[64:]
        self.copied.append(dest)
        self.prepared = None
        skip = 0 if dest else 64
        self.pending = (dest + skip, source + skip, size - skip)
        return 0

    def _flash_command(self, row: bytes) -> int:
        op, *args = row.split()
        if self.pending is not None:
            assert op == b"M"
        if op == b"P":
            first, last = map(int, args)
            assert 0 <= first <= last < len(_SECTORS) - 1
            self.prepared = (first, last)
        elif op == b"E":
            first, last = map(int, args)
            assert self.prepared == (first, last)
            self.prepared = None
            self.erased.append((first, last))
            if first == 0:
                assert last == 0 and self.memory[_RAM] == self.expected[:4096]
            else:
                assert first == 1 and self.flash[:4096] == self.expected[:4096]
                assert _SECTORS[last] < len(self.expected) <= _SECTORS[last + 1]
            start, end = _SECTORS[first], _SECTORS[last + 1]
            self.flash = self.flash[:start] + b"\xff" * (end - start) + self.flash[end:]
        elif op == b"C":
            dest, source, size = map(int, args)
            return self._copy(dest, source, size)
        elif op == b"M":
            dest, source, size = map(int, args)
            assert (dest, source, size) == self.pending
            assert self.flash[dest : dest + size] == self._read(source, size)
            self.pending = None
            if dest == 4096 and self.fail == "bad application":
                self.flash = self.flash[:4096] + bytes(64) + self.flash[4160:]
        elif row == b"G 0 A\r\n":
            assert self.flash.startswith(self.expected)
            assert self.jobs[-1] == (b"HASH", len(self.expected))
            if self.copied:
                assert self.copied[-1] == 4096
            self.started = True
        else:
            return super()._flash_command(row)
        return 0
