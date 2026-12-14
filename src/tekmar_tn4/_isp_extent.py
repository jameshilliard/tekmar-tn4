"""LPC2146 sector boundaries and one-time application partition checks."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._firmware_info import INSPECTOR_CAPACITY, INSPECTOR_FOOTER, INSPECTOR_MAGIC
from ._isp_inspection import FLASH_BYTES, VECTOR_BYTES, inspect_flash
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


async def verify_migration(wire: Wire, *, stock: bool, carrier: bool) -> None:
    """Claim the application partition only after ruling out unrelated data."""
    # Stock has already been fingerprinted. The old single-image layout has
    # no length field, so find its footer and verify it over physical flash.
    start = STOCK_WINDOW if stock else VECTOR_BYTES
    tail = await read_memory(wire, start, IMAGE_LIMIT - start)
    if len(tail) != IMAGE_LIMIT - start:
        msg = "incomplete migration read"
        raise UnknownFirmwareError(msg)
    if stock:
        if tail.strip(b"\xff"):
            msg = "unidentified data beyond the stock firmware window"
            raise UnknownFirmwareError(msg)
        return
    pos = tail.rfind(INSPECTOR_MAGIC)
    end = pos + INSPECTOR_FOOTER.size
    if pos >= 0 and end <= len(tail) and not tail[end:].strip(b"\xff"):
        _, size, digest = INSPECTOR_FOOTER.unpack_from(tail, pos)
        if bool(size) == carrier and size <= INSPECTOR_CAPACITY and not size % 4:
            actual = await inspect_flash(wire, start + end - len(digest))
            if actual.digest == digest:
                return
    msg = "unverified single-image firmware or unidentified flash contents"
    raise UnknownFirmwareError(msg)
