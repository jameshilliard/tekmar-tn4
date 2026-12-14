import binascii
import unittest
from hashlib import sha256
from unittest.mock import AsyncMock, patch

from tekmar_tn4 import FirmwareInfo, FirmwareTarget, ProtocolError
from tekmar_tn4._isp_identity import Layout, identify_rom_target
from tekmar_tn4._isp_inspection import Inspection
from tekmar_tn4._isp_io import read_memory
from tekmar_tn4._wire import Wire

from .test_bridge import build_record


class FirmwareIdentityTests(unittest.IsolatedAsyncioTestCase):
    def test_identity_is_exact_and_retains_unknown_targets(self) -> None:
        assert FirmwareInfo.decode(build_record("a" * 40, 485, 1)) == FirmwareInfo(
            485,
            1,
            "a" * 40,
        )
        record = build_record()
        assert FirmwareInfo.decode(record) == FirmwareInfo(482, 2, None)
        for invalid in (
            record[:-1],
            record + b"\0",
            b"BADMAGIC" + record[8:],
            build_record("A" * 40),
            record[:-1] + b"X",
            build_record(model=0),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                FirmwareInfo.decode(invalid)

    async def test_target_confirmation_cannot_override_unknown_flash_or_mismatch(
        self,
    ) -> None:
        wire = AsyncMock(spec=Wire)
        expected = FirmwareTarget.LATE_482
        with patch("tekmar_tn4._isp_identity.read_memory", return_value=b"\xff" * 52):
            for target in (None, *FirmwareTarget):
                with self.assertRaisesRegex(ProtocolError, "unidentified"):
                    await identify_rom_target(wire, confirmed=target)
        for record in (
            build_record(model=485),
            build_record(profile=1),
            build_record()[:-1],
        ):
            with (
                patch("tekmar_tn4._isp_identity.read_memory", return_value=record),
                self.assertRaises(ProtocolError),
            ):
                await identify_rom_target(wire, confirmed=expected)
        wire.write.assert_not_awaited()

    async def test_stock_sample_requires_full_application_match(self) -> None:
        wire = AsyncMock(spec=Wire)
        sample, app = bytes(range(52)), bytes(range(200)) * 3
        for target in FirmwareTarget:
            known = {
                sha256(sample).hexdigest(): (
                    target,
                    len(app),
                    sha256(app).hexdigest(),
                ),
            }
            with (
                patch.dict("tekmar_tn4._isp_identity._STOCK", known, clear=True),
                patch("tekmar_tn4._isp_identity.read_memory", return_value=sample),
                patch("tekmar_tn4._isp_identity.inspect_flash") as inspect,
            ):
                good = Inspection(sha256(app).digest(), bytes(64))
                wrong_vectors = Inspection(
                    sha256(bytes(64) + app[64:]).digest(),
                    bytes(64),
                )
                inspect.side_effect = (good, wrong_vectors, good)
                assert await identify_rom_target(wire) == (target, Layout.STOCK)
                inspect.assert_awaited_once_with(wire, len(app))
                with self.assertRaisesRegex(ProtocolError, "fingerprint"):
                    await identify_rom_target(wire, confirmed=target)
                other = next(t for t in FirmwareTarget if t is not target)
                with self.assertRaisesRegex(ProtocolError, "target mismatch"):
                    await identify_rom_target(wire, confirmed=other)
        wire.write.assert_not_awaited()

    async def test_corrupt_isp_data_is_never_acknowledged(self) -> None:
        wire = AsyncMock(spec=Wire)
        wire.line.side_effect = [
            b"R 256 52",
            b"M",
        ]  # correct first count, truncated body
        with self.assertRaisesRegex(ProtocolError, "invalid ISP"):
            await read_memory(wire, 256, 52)
        wire.write.assert_awaited_once_with(b"R 256 52\r\n")
        wire.reset_mock()
        line = binascii.b2a_uu(bytes(4)).rstrip(b"\n")
        wire.line.side_effect = [b"R 256 4", line]
        wire.expect.side_effect = [None, ProtocolError("bad checksum")]
        with self.assertRaisesRegex(ProtocolError, "checksum"):
            await read_memory(wire, 256, 4)
        wire.write.assert_awaited_once_with(b"R 256 4\r\n")
