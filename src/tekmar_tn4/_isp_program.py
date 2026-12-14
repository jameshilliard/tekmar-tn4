"""Program the LPC2146 through ROM ISP without retrying erase, copy or Go."""

from __future__ import annotations

from enum import Enum, auto
from hashlib import sha256
from typing import TYPE_CHECKING

from ._firmware_info import (
    FIRMWARE_INFO,
    FIRMWARE_INFO_OFFSET,
    FIRMWARE_MAGIC,
    RECOVERY_SEAL,
    RECOVERY_SIZE,
    FirmwareInfo,
    FirmwareTarget,
)
from ._isp_extent import PAGE, sector, verify_migration
from ._isp_identity import Layout, require_target
from ._isp_inspection import VECTOR_BYTES, inspect_flash, require_unprotected
from ._isp_io import SRAM, command, read_memory, write_ram
from .exceptions import ProtocolError, UnknownFirmwareError

if TYPE_CHECKING:
    from ._wire import Wire

_VECTOR_PAGE = 256  # Smallest ROM copy, including all eight checksum words.


class _Recovery(Enum):
    CURRENT = auto()
    REPLACE = auto()
    FINISH_VECTORS = auto()


async def _recovery_action(
    wire: Wire,
    target: FirmwareTarget,
    recovery: bytes,
) -> _Recovery:
    # A missing/torn application is repairable. Two intact but conflicting
    # board records are not grounds for choosing one board over the other.
    record = await read_memory(wire, FIRMWARE_INFO_OFFSET, FIRMWARE_INFO.size)
    if record.startswith(FIRMWARE_MAGIC):
        try:
            app = FirmwareInfo.decode(record)
        except ValueError:
            pass
        else:
            require_target(app.target, target.value)
    seal = await read_memory(wire, RECOVERY_SEAL, RECOVERY_SIZE - RECOVERY_SEAL)
    physical = await inspect_flash(wire, RECOVERY_SEAL)
    if physical.digest == seal:
        if seal == recovery[RECOVERY_SEAL:]:
            return _Recovery.CURRENT
        return _Recovery.REPLACE
    # Power may have failed after installing the body but before committing
    # the vectors. Resume only an exact match, including the erased page.
    pending = b"\xff" * _VECTOR_PAGE + recovery[_VECTOR_PAGE:RECOVERY_SEAL]
    if seal == recovery[RECOVERY_SEAL:] and physical.digest == sha256(pending).digest():
        return _Recovery.FINISH_VECTORS
    msg = "unverified recovery sector; cannot establish hardware profile"
    raise UnknownFirmwareError(msg)


async def _erase(wire: Wire, first: int, last: int) -> None:
    await command(wire, f"P {first} {last}")
    await command(wire, f"E {first} {last}")


async def _copy(wire: Wire, dest: int, source: int, size: int) -> None:
    number = sector(dest)
    await command(wire, f"P {number} {number}")
    await command(wire, f"C {dest} {source} {size}")
    # ROM remaps the first 64 bytes. Verify physical flash by SHA-256 below.
    skip = VECTOR_BYTES if dest == 0 else 0
    await command(wire, f"M {dest + skip} {source + skip} {size - skip}")


async def _verify(wire: Wire, data: bytes) -> None:
    if (await inspect_flash(wire, len(data))).digest != sha256(data).digest():
        msg = f"physical flash verification failed for {len(data)} bytes"
        raise ProtocolError(msg)


async def _install_recovery(wire: Wire, recovery: bytes, action: _Recovery) -> None:
    staged = recovery if action is _Recovery.REPLACE else recovery[:_VECTOR_PAGE]
    await write_ram(wire, SRAM, staged)
    if await read_memory(wire, SRAM, len(staged)) != staged:
        msg = "recovery SRAM readback mismatch"
        raise ProtocolError(msg)
    await command(wire, "U 23130")
    if action is _Recovery.REPLACE:
        await _erase(wire, 0, 0)
        # Keep the LPC vector checksum invalid until all other bytes compare.
        for offset in range(_VECTOR_PAGE, RECOVERY_SIZE, _VECTOR_PAGE):
            await _copy(wire, offset, SRAM + offset, _VECTOR_PAGE)
    await _copy(wire, 0, SRAM, _VECTOR_PAGE)
    await _verify(wire, recovery)


async def _install_application(wire: Wire, image: bytes) -> None:
    padded = image + b"\xff" * (-len(image) % PAGE)
    # Commit the application vectors, build record and sealed length last.
    offsets = [*range(RECOVERY_SIZE + PAGE, len(padded), PAGE), RECOVERY_SIZE]
    for offset in offsets:
        await write_ram(wire, SRAM, padded[offset : offset + PAGE])
        if offset == offsets[0]:
            await command(wire, "U 23130")
            await _erase(wire, sector(RECOVERY_SIZE), sector(len(image) - 1))
        await _copy(wire, offset, SRAM, PAGE)
    await _verify(wire, image)


async def program_if_needed(
    wire: Wire,
    target: FirmwareTarget,
    layout: Layout,
    image: bytes,
    *,
    rewrite: bool,
) -> bool:
    """Check ownership and return whether a verified image needed updating."""
    recovery = image[:RECOVERY_SIZE]
    if layout is Layout.RECOVERY:
        if (
            not rewrite
            and (await inspect_flash(wire, len(image))).digest == sha256(image).digest()
        ):
            return False
        action = await _recovery_action(wire, target, recovery)
    else:
        await verify_migration(
            wire,
            stock=layout is Layout.STOCK,
            carrier=target is FirmwareTarget.EARLY_482,
        )
        action = _Recovery.REPLACE
    await require_unprotected(wire)
    if action is not _Recovery.CURRENT:
        await _install_recovery(wire, recovery, action)
    await _install_application(wire, image)
    return True
