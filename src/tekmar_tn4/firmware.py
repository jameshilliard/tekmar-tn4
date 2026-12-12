"""Install only the bundled LPC2146 image using the documented ROM ISP."""

from __future__ import annotations

import asyncio
import struct
from dataclasses import dataclass
from hashlib import sha256
from importlib.resources import files
from typing import TYPE_CHECKING

from ._firmware_info import (
    FIRMWARE_INFO,
    FIRMWARE_INFO_OFFSET,
    INSPECTOR_FOOTER,
    FirmwareInfo,
    FirmwareTarget,
    inspection_code,
)
from ._isp_backup import backup_flash
from ._isp_extent import IMAGE_LIMIT, PAGE, erase_through, sector
from ._isp_identity import (
    identify_rom_target,
    require_target,
    supported_target,
)
from ._isp_inspection import VECTOR_BYTES, inspect_flash, require_unprotected
from ._isp_io import (
    SRAM,
    command,
    rom_ready,
    synchronize,
    write_ram,
)
from .bridge import BridgeClient
from .exceptions import (
    FirmwareImageUnavailableError,
    ProtocolError,
    UnknownFirmwareError,
)
from .management import decode_firmware_info

if TYPE_CHECKING:
    from pathlib import Path

    from ._wire import GatewayEndpoint, Wire

_TEXT_START = 0x200
_VECTOR_INSTRUCTION = 0xE59FF018
_CHECKSUM_SLOT = 5


@dataclass(frozen=True, slots=True)
class FirmwareBundle:
    info: FirmwareInfo
    image: bytes

    @classmethod
    def load(cls, target: FirmwareTarget) -> FirmwareBundle:
        try:
            image = (
                files("tekmar_tn4")
                .joinpath("_images", f"{target.slug}.bin")
                .read_bytes()
            )
        except FileNotFoundError as err:
            msg = "No flash image in this source checkout; install from the sdist"
            raise FirmwareImageUnavailableError(msg) from err
        info = decode_firmware_info(
            image[FIRMWARE_INFO_OFFSET : FIRMWARE_INFO_OFFSET + FIRMWARE_INFO.size],
        )
        require_target(info.target, target.value)
        if not _TEXT_START < len(image) <= IMAGE_LIMIT:
            msg = "invalid bundled flash image length"
            raise ProtocolError(msg)
        try:
            code = inspection_code(image, carrier=target is FirmwareTarget.EARLY_482)
        except ValueError as err:
            raise ProtocolError(str(err)) from err
        app_end = len(image) - INSPECTOR_FOOTER.size - len(code)
        if (
            info.revision is None
            or sum(struct.unpack_from("<8I", image)) & 0xFFFFFFFF
            or image[0x1FC:0x200] != b"\xff" * 4
            or any(
                v != _VECTOR_INSTRUCTION
                for i, v in enumerate(struct.unpack_from("<8I", image))
                if i != _CHECKSUM_SLOT
            )
            or any(
                v % 4 or not _TEXT_START <= v < app_end
                for v in struct.unpack_from("<8I", image, 32)
            )
        ):
            msg = "invalid bundled flash image or revision"
            raise ProtocolError(msg)
        return cls(info, image)


async def _program(wire: Wire, image: bytes, last: int) -> None:
    """UM10139 chapter 21. Never retry an ambiguous erase or copy."""
    await require_unprotected(wire)
    padded = image + bytes([0xFF]) * (-len(image) % PAGE)
    # Stage and checksum a page before unlocking flash. Program boot vectors last.
    offsets = [*range(PAGE, len(padded), PAGE), 0]
    await write_ram(wire, SRAM, padded[offsets[0] : offsets[0] + PAGE])
    await command(wire, "U 23130")
    await command(wire, f"P 0 {last}")
    await command(wire, f"E 0 {last}")
    for index, offset in enumerate(offsets):
        if index:
            await write_ram(wire, SRAM, padded[offset : offset + PAGE])
        page_sector = sector(offset)
        await command(wire, f"P {page_sector} {page_sector}")
        await command(wire, f"C {offset} {SRAM} {PAGE}")
        # ROM remaps its own vector table over the first 64 bytes.
        skip = 0 if offset else VECTOR_BYTES
        await command(wire, f"M {offset + skip} {SRAM + skip} {PAGE - skip}")
    await wire.write(b"G 0 A\r\n")


async def install_firmware(
    endpoint: GatewayEndpoint,
    *,
    from_rom: bool = False,
    confirm_target: FirmwareTarget | None = None,
    rewrite: bool = False,
    backup_dir: Path | None = None,
) -> bool:
    """Install the bundled custom image. Return False if already current.

    Manual migration from stock requires physical ROM entry.
    An explicit target is an assertion, never permission to replace unknown flash.
    An unidentified image is backed up privately and left in ISP.
    Rewriting a matching image is only for explicit ROM recovery.
    Neither option can override a detected board mismatch.
    """
    if (confirm_target is not None or rewrite) and not from_rom:
        msg = "explicit target confirmation or rewrite requires --from-rom"
        raise ProtocolError(msg)
    async with endpoint.connect() as wire:
        running_bundle = None
        if not await rom_ready(wire):
            if from_rom:
                msg = "no confirmed LPC2146 ROM on the selected endpoint"
                raise ProtocolError(msg)
            bridge = BridgeClient(wire)
            caps = await bridge.identify(for_installation=True)
            info = await bridge.firmware_info()
            target = supported_target(info.target)
            if caps.ports != target.ports and not (
                caps.ports == 0 and target is FirmwareTarget.GATEWAY_485
            ):
                msg = "gateway capabilities do not match the running firmware target"
                raise ProtocolError(msg)
            running_bundle = await asyncio.to_thread(
                FirmwareBundle.load,
                target,
            )
            if info == running_bundle.info and caps.ports == target.ports:
                return False
            await bridge.enter_update_mode()
            await asyncio.sleep(0.1)
            await synchronize(wire)
        bundle, changed = await _provision(
            wire,
            running_bundle=running_bundle,
            confirmed=confirm_target,
            rewrite=rewrite,
            save_unknown=True,
            backup_dir=backup_dir,
        )
        await asyncio.sleep(0.15)
    await _verify_boot(endpoint, bundle)
    return changed


async def _provision(
    wire: Wire,
    *,
    running_bundle: FirmwareBundle | None = None,
    confirmed: FirmwareTarget | None = None,
    rewrite: bool = False,
    save_unknown: bool = False,
    backup_dir: Path | None = None,
) -> tuple[FirmwareBundle, bool]:
    try:
        target, info = await identify_rom_target(wire, confirmed=confirmed)
        if running_bundle is None:
            bundle = await asyncio.to_thread(FirmwareBundle.load, target)
        else:
            require_target(target.value, running_bundle.info.target)
            bundle = running_bundle
        if info == bundle.info and not rewrite:
            result = await inspect_flash(wire, len(bundle.image))
            if result.digest == sha256(bundle.image).digest():
                await command(wire, "U 23130")
                await wire.write(b"G 0 A\r\n")
                return bundle, False
        last = await erase_through(
            wire,
            len(bundle.image),
            custom=info is not None,
            carrier=target is FirmwareTarget.EARLY_482,
        )
    except UnknownFirmwareError as err:
        if not save_unknown:
            raise
        path = await backup_flash(wire, backup_dir)
        msg = f"{err}; flash untouched; verified backup: {path}"
        raise UnknownFirmwareError(msg) from err
    await _program(wire, bundle.image, last)
    return bundle, True


async def provision_if_rom(endpoint: GatewayEndpoint) -> bool:
    """Flash a positively identified, idle ROM. Leave applications untouched."""
    async with endpoint.connect() as wire:
        if not await rom_ready(wire):
            return False
        bundle, changed = await _provision(wire)
        await asyncio.sleep(0.15)
    await _verify_boot(endpoint, bundle)
    return changed


async def backup_firmware(
    endpoint: GatewayEndpoint,
    directory: Path | None = None,
) -> Path:
    """Save and verify all LPC2146 user flash; require and leave the gateway in ISP."""
    async with endpoint.connect() as wire:
        if not await rom_ready(wire):
            msg = "backup requires the gateway to already be in LPC2146 ROM ISP"
            raise ProtocolError(msg)
        return await backup_flash(wire, directory)


async def _verify_boot(endpoint: GatewayEndpoint, bundle: FirmwareBundle) -> None:
    # Open a fresh stream: some ROMs leave a partial Go reply behind.
    async with endpoint.connect() as wire:
        bridge = BridgeClient(wire)
        caps = await bridge.identify()
        if (
            await bridge.firmware_info() != bundle.info
            or caps.ports != supported_target(bundle.info.target).ports
        ):
            msg = "gateway did not boot the programmed target and revision"
            raise ProtocolError(msg)
