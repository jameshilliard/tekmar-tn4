from __future__ import annotations

import json
import unittest
from contextlib import redirect_stderr
from hashlib import sha256
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from tekmar_tn4 import (
    FirmwareTarget,
    ProtocolError,
    UnknownFirmwareError,
    backup_firmware,
    install_firmware,
)
from tekmar_tn4._isp_identity import Layout, identify_rom_target
from tekmar_tn4._isp_io import rom_ready
from tekmar_tn4.cli import build_parser, run
from tekmar_tn4.firmware import provision_if_rom

from .isp_rom import FLASH_SIZE, TEST_CODE, ReadOnlyRom
from .test_bridge import listen


class InspectionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.rom = ReadOnlyRom()
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(
            patch(
                "tekmar_tn4._isp_inspection._load_inspector",
                return_value=TEST_CODE,
            ),
        )

    async def test_backup_cli_and_duplicate_capture(self) -> None:
        digest = sha256(self.rom.flash).hexdigest()
        path = self.directory / f"lpc2146-{digest}.bin"
        async with listen(self.rom.serve) as endpoint:
            args = build_parser().parse_args(
                [
                    "backup-firmware",
                    "--tcp",
                    f"{endpoint.address}:{endpoint.port}",
                    "--baudrate",
                    "187500",
                    "--backup-dir",
                    str(self.directory),
                    "--json",
                ],
            )
            stdout = StringIO()
            assert await run(args, stdout=stdout) == 0
            assert json.loads(stdout.getvalue()) == {"backup": str(path)}
            assert path.stat().st_mode & 0o777 == 0o600
            assert path.read_bytes() == self.rom.flash
            self.rom.flash_reads.clear()
            assert await backup_firmware(endpoint, self.directory) == path
            assert self.rom.flash_reads == [(0x1FC, 4)]
            assert self.rom.jobs == [(b"DUMP", FLASH_SIZE)] * 2

    def test_backup_command_rejects_programming_options(self) -> None:
        parser = build_parser()
        for flag in ("--auto-update", "--confirm", "--rewrite", "--vendor"):
            with (
                self.subTest(flag=flag),
                redirect_stderr(StringIO()),
                self.assertRaises(SystemExit),
            ):
                parser.parse_args(["backup-firmware", "--serial", "PORT", flag])

    async def test_unknown_never_flashes_with_target_and_rewrite(self) -> None:
        async with listen(self.rom.serve) as endpoint:
            with self.assertRaisesRegex(UnknownFirmwareError, "unidentified"):
                await provision_if_rom(endpoint)
            assert not self.rom.jobs
            with self.assertRaisesRegex(UnknownFirmwareError, "verified backup"):
                await install_firmware(
                    endpoint,
                    from_rom=True,
                    rewrite=True,
                    confirm_target=FirmwareTarget.GATEWAY_485,
                    backup_dir=self.directory,
                )
        assert self.rom.jobs == [(b"DUMP", FLASH_SIZE)]
        assert next(self.directory.iterdir()).read_bytes() == self.rom.flash

    async def test_stock_hash_and_vector_mismatch(self) -> None:
        length = 0x8468
        catalog = {
            sha256(self.rom.flash[256:308]).hexdigest(): (
                FirmwareTarget.GATEWAY_485,
                length,
                sha256(self.rom.flash[:length]).hexdigest(),
            ),
        }
        with patch.dict("tekmar_tn4._isp_identity._STOCK", catalog, clear=True):
            async with listen(self.rom.serve) as endpoint:
                async with endpoint.connect() as wire:
                    assert await rom_ready(wire)
                    assert await identify_rom_target(wire) == (
                        FirmwareTarget.GATEWAY_485,
                        Layout.STOCK,
                    )
                assert self.rom.jobs == [(b"HASH", length)]
                assert self.rom.flash_reads == [(256, 52), (0x1FC, 4)]
                self.rom.flash = b"X" + self.rom.flash[1:]
                with self.assertRaisesRegex(
                    UnknownFirmwareError,
                    "fingerprint.*verified backup",
                ):
                    await install_firmware(
                        endpoint,
                        from_rom=True,
                        backup_dir=self.directory,
                    )
        assert self.rom.jobs == [
            (b"HASH", length),
            (b"HASH", length),
            (b"DUMP", FLASH_SIZE),
        ]
        assert next(self.directory.iterdir()).read_bytes() == self.rom.flash

    async def test_failed_inspection_never_publishes_a_dump(self) -> None:
        for reason in (
            "protected",
            "denied",
            "bad upload",
            "handoff",
            "nonce",
            "bad download",
        ):
            self.rom = ReadOnlyRom()
            self.rom.fail = reason
            with self.subTest(reason=reason):
                async with listen(self.rom.serve) as endpoint:
                    with self.assertRaises(ProtocolError):
                        await backup_firmware(endpoint, self.directory)
                assert not list(self.directory.iterdir())
                if reason in {"protected", "denied"}:
                    assert not self.rom.memory
                if reason in {"protected", "denied", "bad upload"}:
                    assert not self.rom.jobs

    async def test_conflicting_file_is_preserved(self) -> None:
        path = self.directory / f"lpc2146-{sha256(self.rom.flash).hexdigest()}.bin"
        path.write_bytes(b"existing")
        async with listen(self.rom.serve) as endpoint:
            with self.assertRaisesRegex(ProtocolError, "conflicting backup"):
                await backup_firmware(endpoint, self.directory)
        assert path.read_bytes() == b"existing"
        assert self.rom.flash_reads == [(0x1FC, 4)]

    async def test_slow_hash_only_repeats_autobaud(self) -> None:
        self.rom.fail = "slow"
        async with listen(self.rom.serve) as endpoint:
            path = await backup_firmware(endpoint, self.directory)
        assert path.read_bytes() == self.rom.flash
        assert self.rom.jobs == [(b"DUMP", FLASH_SIZE)]

    async def test_wrong_mcu_never_uploads_an_inspector(self) -> None:
        self.rom.part = 123
        async with listen(self.rom.serve) as endpoint:
            with self.assertRaises(ProtocolError):
                await backup_firmware(endpoint, self.directory)
        assert not self.rom.flash_reads and not self.rom.memory
        assert not list(self.directory.iterdir())
