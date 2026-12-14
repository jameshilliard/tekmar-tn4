"""Install only the bundled LPC2146 image using the documented ROM ISP."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from importlib.resources import files
from typing import TYPE_CHECKING

from ._firmware_info import (
    FIRMWARE_INFO,
    FIRMWARE_INFO_OFFSET,
    INSPECTOR_FOOTER,
    FirmwareInfo,
    FirmwareTarget,
    check_flash_layout,
    inspection_code,
)
from ._isp_backup import backup_flash
from ._isp_extent import IMAGE_LIMIT
from ._isp_identity import (
    identify_rom_target,
    require_target,
    supported_target,
)
from ._isp_io import command, rom_ready, synchronize
from ._isp_program import program_if_needed
from .bridge import BridgeClient
from .client_presence import new_session_id
from .exceptions import (
    FirmwareImageUnavailableError,
    PeerFirmwareError,
    ProtocolError,
    UnknownFirmwareError,
)
from .management import BridgeFeature, decode_firmware_info

if TYPE_CHECKING:
    from pathlib import Path

    from ._wire import GatewayEndpoint, Wire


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
        if info.revision is None or len(image) > IMAGE_LIMIT:
            msg = "invalid bundled flash image length or revision"
            raise ProtocolError(msg)
        try:
            code = inspection_code(image, carrier=target is FirmwareTarget.EARLY_482)
            app_end = len(image) - INSPECTOR_FOOTER.size - len(code)
            check_flash_layout(image, info.target, app_end)
        except ValueError as err:
            raise ProtocolError(str(err)) from err
        return cls(info, image)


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
    owner = None
    async with endpoint.connect() as wire:
        running_bundle = None
        if await rom_ready(wire):
            if wire.updates.following:
                msg = "another updater left the gateway in ISP; use exclusive recovery"
                raise ProtocolError(msg)
        else:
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
            if wire.updates.following:
                msg = "another client installed a different build; replacement deferred"
                raise PeerFirmwareError(msg)
            if caps.features & BridgeFeature.UPDATE_SESSION:
                owner = await bridge.acquire_update()
            else:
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
    await _verify_boot(endpoint, bundle, owner)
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
        target, layout = await identify_rom_target(wire, confirmed=confirmed)
        if running_bundle is None:
            bundle = await asyncio.to_thread(FirmwareBundle.load, target)
        else:
            require_target(target.value, running_bundle.info.target)
            bundle = running_bundle
        changed = await program_if_needed(
            wire,
            target,
            layout,
            bundle.image,
            rewrite=rewrite,
        )
    except UnknownFirmwareError as err:
        if not save_unknown:
            raise
        path = await backup_flash(wire, backup_dir)
        msg = f"{err}; flash untouched; verified backup: {path}"
        raise UnknownFirmwareError(msg) from err
    # The physical hash inspector returns to a fresh, locked ROM session.
    await command(wire, "U 23130")
    await command(wire, "G 0 A")
    return bundle, changed


async def provision_if_rom(endpoint: GatewayEndpoint) -> bool:
    """Flash a positively identified, idle ROM. Leave applications untouched."""
    async with endpoint.connect() as wire:
        if not await rom_ready(wire):
            return False
        if wire.updates.following:
            msg = "another updater left the gateway in ISP; use exclusive recovery"
            raise ProtocolError(msg)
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


async def _verify_boot(
    endpoint: GatewayEndpoint,
    bundle: FirmwareBundle,
    owner: int | None = None,
) -> None:
    # Recovery hashes flash on the crystal clock before starting the UART.
    # Only repeat read-only identification, never the preceding Go command.
    async with asyncio.timeout(15):
        while True:
            async with endpoint.connect(updater=owner) as wire:
                bridge = BridgeClient(wire)
                try:
                    caps = await bridge.identify()
                except TimeoutError:
                    continue
                if (
                    await bridge.firmware_info() != bundle.info
                    or caps.ports != supported_target(bundle.info.target).ports
                ):
                    msg = "gateway did not boot the programmed target and revision"
                    raise ProtocolError(msg)
                if caps.features & BridgeFeature.UPDATE_SESSION:
                    await bridge.complete_update(owner or new_session_id())
                return
