"""Bound the LPC2146 erase range and protect sectors beyond stock firmware."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._firmware_info import INSPECTOR_CAPACITY, INSPECTOR_FOOTER, INSPECTOR_MAGIC
from ._isp_inspection import FLASH_BYTES, inspect_flash
from ._isp_io import read_memory
from .exceptions import UnknownFirmwareError

if TYPE_CHECKING:
    from ._wire import Wire

PAGE = 4096
LARGE_SECTOR = 0x8000
STOCK_WINDOW = 2 * LARGE_SECTOR
IMAGE_LIMIT = FLASH_BYTES


def sector(address: int) -> int:
    if not 0 <= address < IMAGE_LIMIT:
        msg = "address outside custom flash window"
        raise ValueError(msg)
    if address < LARGE_SECTOR:
        return address // PAGE
    return LARGE_SECTOR // PAGE + (address - LARGE_SECTOR) // LARGE_SECTOR


async def _verified_end(
    wire: Wire,
    start: int,
    tail: bytes,
    *,
    carrier: bool,
) -> int | None:
    pos = tail.rfind(INSPECTOR_MAGIC)
    end = pos + INSPECTOR_FOOTER.size
    if pos < 0 or end > len(tail) or tail[end:].strip(b"\xff"):
        return None
    _, size, digest = INSPECTOR_FOOTER.unpack_from(tail, pos)
    if bool(size) != carrier or size > INSPECTOR_CAPACITY or size % 4:
        return None
    # The ROM's first 64 visible bytes are remapped, so hash physical flash.
    actual = await inspect_flash(wire, start + end - len(digest))
    return start + end if actual.digest == digest else None


async def erase_through(wire: Wire, length: int, *, custom: bool, carrier: bool) -> int:
    """Authorize only incoming sectors and a verified former image, before erase."""
    last = sector(length - 1)
    if not custom and length <= STOCK_WINDOW:
        return last
    # Include a footer straddling the original application boundary. Read
    # farther only if we need to find the end of a longer installed image.
    start = STOCK_WINDOW - INSPECTOR_FOOTER.size
    required = max(
        STOCK_WINDOW + LARGE_SECTOR,
        (length + LARGE_SECTOR - 1) // LARGE_SECTOR * LARGE_SECTOR,
    )
    tail = b""
    for stop in range(required, IMAGE_LIMIT + 1, LARGE_SECTOR):
        offset = start + len(tail)
        tail += await read_memory(wire, offset, stop - offset)
        if len(tail) != stop - start:
            msg = "incomplete extension sector read"
            raise UnknownFirmwareError(msg)
        if not tail[INSPECTOR_FOOTER.size :].strip(b"\xff"):
            return last
        if not custom:
            break
        end = await _verified_end(wire, start, tail, carrier=carrier)
        if end is not None:
            return max(last, sector(end - 1))
    if length <= STOCK_WINDOW:
        return last  # No unknown extension sector would be erased.
    msg = "additional sector is neither blank nor part of a verified custom image"
    raise UnknownFirmwareError(msg)
