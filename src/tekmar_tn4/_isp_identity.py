"""Identify the installed target before permitting any flash programming."""

from __future__ import annotations

from enum import Enum, auto
from hashlib import sha256
from typing import TYPE_CHECKING

from ._firmware_info import (
    FIRMWARE_INFO,
    FIRMWARE_MAGIC,
    RECOVERY_MAGIC,
    RECOVERY_OFFSET,
    RECOVERY_RECORD,
    FirmwareInfo,
    FirmwareTarget,
)
from ._isp_inspection import inspect_flash
from ._isp_io import read_memory
from .exceptions import ProtocolError, UnknownFirmwareError

if TYPE_CHECKING:
    from ._wire import Wire

# Sample at 0x100 -> board, application end (exclusive),
# SHA-256 of flash[0:end], including the physical application vectors.
_STOCK = {
    "408fd9171e0f0973d0fbb127efb1f7f17e31a059a0066e649cdcdf38c8129d21": (
        FirmwareTarget.EARLY_482,
        0xA284,
        "ebfbe512540ecfeb32775f9edf55b4daaaf542afaea272b97941a8e6985b0f19",
    ),
    "ea27cd70351cd7cc9dfbf60324758994a33cf01273432ffd2f390e659fc17b11": (
        FirmwareTarget.LATE_482,
        0xC5D4,
        "a358f7f2af114f3146e655947dc8436cb5e4e7d2556d0e16406ee61380e0d734",
    ),
    "2c667b95458d727d2beca5cd30b88868e6827bfe717b0813d6b1cab848eb0f61": (
        FirmwareTarget.GATEWAY_485,
        0x8468,
        "bcd25be163a429b2c8d1404939fb6cf63e42feb22232ee879ce6f0c9fc9f9b6b",
    ),
}


class Layout(Enum):
    STOCK = auto()
    SINGLE_IMAGE = auto()
    RECOVERY = auto()


def require_target(actual: tuple[int, int], expected: tuple[int, int]) -> None:
    if actual != expected:
        msg = f"firmware target mismatch: found {actual}, expected {expected}"
        raise ProtocolError(msg)


def supported_target(key: tuple[int, int]) -> FirmwareTarget:
    try:
        return FirmwareTarget(key)
    except ValueError as err:
        msg = f"unsupported firmware target: {key}"
        raise ProtocolError(msg) from err


async def identify_rom_target(
    wire: Wire,
    *,
    confirmed: FirmwareTarget | None = None,
) -> tuple[FirmwareTarget, Layout]:
    """Select the candidate bundle. Verify installed ownership before erasing."""
    record = await read_memory(wire, RECOVERY_OFFSET, FIRMWARE_INFO.size)
    if record.startswith(RECOVERY_MAGIC):
        _, model, profile = RECOVERY_RECORD.unpack_from(record)
        target = supported_target((model, profile))
        layout = Layout.RECOVERY
    elif record.startswith(FIRMWARE_MAGIC):
        try:
            info = FirmwareInfo.decode(record)
        except ValueError as err:
            msg = "unidentified ISP firmware: malformed target record"
            raise UnknownFirmwareError(msg) from err
        target = supported_target(info.target)
        layout = Layout.SINGLE_IMAGE
    elif stock := _STOCK.get(sha256(record).hexdigest()):
        target, length, expected = stock
        if (await inspect_flash(wire, length)).digest.hex() != expected:
            msg = "stock firmware fingerprint did not match the complete application"
            raise UnknownFirmwareError(msg)
        layout = Layout.STOCK
    else:
        msg = "unidentified ISP firmware: no known target record or stock fingerprint"
        raise UnknownFirmwareError(msg)
    if confirmed is not None:
        require_target(target.value, confirmed.value)
    return target, layout
