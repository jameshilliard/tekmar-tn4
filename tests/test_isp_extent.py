from __future__ import annotations

from hashlib import sha256
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from tekmar_tn4._firmware_info import INSPECTOR_MAGIC
from tekmar_tn4._isp_extent import IMAGE_LIMIT, STOCK_WINDOW, sector, verify_migration
from tekmar_tn4._isp_inspection import Inspection
from tekmar_tn4._wire import Wire
from tekmar_tn4.exceptions import UnknownFirmwareError


def _sealed(end: int) -> bytes:
    prefix = bytes(end - 44) + INSPECTOR_MAGIC + bytes(4)
    image = prefix + sha256(prefix).digest()
    return image.ljust(IMAGE_LIMIT, b"\xff")


class ExtendedEraseTests(IsolatedAsyncioTestCase):
    async def check(
        self,
        flash: bytes,
        *,
        custom: bool = True,
    ) -> None:
        async def read(_wire: Wire, start: int, size: int) -> bytes:
            return flash[start : start + size]

        async def inspect(_wire: Wire, size: int) -> Inspection:
            return Inspection(sha256(flash[:size]).digest(), flash[:64])

        with (
            patch("tekmar_tn4._isp_extent.read_memory", read),
            patch("tekmar_tn4._isp_extent.inspect_flash", inspect),
        ):
            await verify_migration(
                AsyncMock(spec=Wire),
                stock=not custom,
                carrier=False,
            )

    async def test_recognizes_a_complete_prior_image_including_crossing_footer(
        self,
    ) -> None:
        for end in (5000, STOCK_WINDOW + 4, STOCK_WINDOW + 1000, 0x18004, IMAGE_LIMIT):
            image = _sealed(end)
            await self.check(image)
            if end <= STOCK_WINDOW:
                continue
            with self.assertRaises(UnknownFirmwareError):
                await self.check(image, custom=False)

    async def test_unknown_tail_or_damaged_prefix_cannot_authorize_an_erase(
        self,
    ) -> None:
        for index in (0, STOCK_WINDOW, 0x17FFF):
            flash = bytearray(_sealed(STOCK_WINDOW + 200))
            flash[index] ^= 1
            with self.assertRaises(UnknownFirmwareError):
                await self.check(bytes(flash))

    async def test_migration_checks_the_whole_application_partition(self) -> None:
        blank = b"\xff" * IMAGE_LIMIT
        await self.check(blank, custom=False)
        with self.assertRaises(UnknownFirmwareError):
            await self.check(blank)
        for flash in (blank[:-1], blank[:-1] + b"\0", _sealed(5000)[:-1] + b"X"):
            for custom in (True, False):
                with self.assertRaises(UnknownFirmwareError):
                    await self.check(flash, custom=custom)

    def test_lpc2146_sector_map(self) -> None:
        for num, start in enumerate(
            (*range(0, 0x8000, 0x1000), *range(0x8000, 0x40000, 0x8000)),
        ):
            self.assertEqual(sector(start), num)
            self.assertEqual(sector(start + (0xFFF if num < 8 else 0x7FFF)), num)
        for address in (-1, 0x40000):
            with self.assertRaises(ValueError):
                sector(address)
