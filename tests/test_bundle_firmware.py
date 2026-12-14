import struct
import unittest
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from tekmar_tn4 import FirmwareTarget
from tekmar_tn4._firmware_info import inspection_code
from tools.bundle_firmware import PACKAGED_TARGETS, sync_gateway_abi, verify_images


class GatewayAbiTests(unittest.TestCase):
    def test_sync_only_the_standalone_firmware_abi(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "tools"
            package = root / "package"
            source.mkdir()
            package.mkdir()
            (source / "bridge_diagnostics.py").touch()
            (source / "firmware_info.py").touch()
            (source / "unrelated.py").touch()
            with self.assertRaisesRegex(RuntimeError, "Stale bundled file"):
                sync_gateway_abi(source, package, check=True)
            sync_gateway_abi(source, package, check=False)
            assert {p.name for p in package.iterdir()} == {
                "_bridge_diagnostics.py",
                "_firmware_info.py",
            }
            (source / "firmware_info.py").write_bytes(b"changed")
            with self.assertRaisesRegex(RuntimeError, "_firmware_info"):
                sync_gateway_abi(source, package, check=True)
            sync_gateway_abi(source, package, check=False)
            sync_gateway_abi(source, package, check=True)


class ImageBundleTests(unittest.TestCase):
    def test_inspector_footer_bounds_and_digest(self) -> None:
        code = bytes(range(32))
        header = bytes(512)
        footer_header = struct.pack("<8sI", b"TN4IMG01", len(code))
        digest = sha256(header + code + footer_header).digest()
        footer = struct.pack("<8sI32s", b"TN4IMG01", len(code), digest)
        assert inspection_code(header + code + footer) == code
        for image in (
            header,
            code + footer,
            header + bytes(32) + footer,
            bytes([1]) + header[1:] + code + footer,
            header + code + footer[:-1],
            header + code + bytes(44),
            header + code + struct.pack("<8sI32s", b"TN4IMG01", 8196, digest),
            header + code + struct.pack("<8sI32s", b"TN4IMG01", 4, digest),
        ):
            with self.subTest(footer=image[-44:]), self.assertRaises(ValueError):
                inspection_code(image)
        plain = header + struct.pack("<8sI", b"TN4IMG01", 0)
        plain += sha256(plain).digest()
        assert inspection_code(plain, carrier=False) == b""
        with self.assertRaises(ValueError):
            inspection_code(plain)
        with self.assertRaises(ValueError):
            inspection_code(header + code + footer, carrier=False)

    def test_runtime_and_release_target_catalogs_match(self) -> None:
        assert {
            target.slug: target.value for target in FirmwareTarget
        } == PACKAGED_TARGETS

    def test_release_requires_all_and_only_matching_boards_and_revisions(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            early, late = root / "482-early.bin", root / "482-late.bin"
            gateway = root / "485.bin"
            images = {"482-early": early, "482-late": late, "485": gateway}

            def image(model: int, profile: int, revision: bytes) -> bytes:
                recovery = struct.pack("<8sHH", b"TN4BOOT1", model, profile)
                return (
                    bytes(256)
                    + recovery.ljust(4096, b"\xff")
                    + struct.pack(
                        "<8sHH40s",
                        b"TEKMARFW",
                        model,
                        profile,
                        revision,
                    )
                )

            rev = b"a" * 40
            early.write_bytes(image(482, 1, rev))
            late.write_bytes(image(482, 2, rev))
            gateway.write_bytes(image(485, 1, rev))
            verify_images(images)
            verify_images(images, rev.decode())
            for wrong_set in (
                {"482-late": late},
                {**images, "bridge": early},
                {"482-early": early, "482-late": late},
            ):
                with (
                    self.subTest(names=tuple(wrong_set)),
                    self.assertRaisesRegex(
                        RuntimeError,
                        "exactly",
                    ),
                ):
                    verify_images(wrong_set)
            for bad in (
                image(482, 1, rev)[:4096] + image(482, 2, rev)[4096:],
                image(482, 1, rev),
                image(485, 1, rev),
                image(482, 2, b"b" * 40),
                image(482, 2, b"unversioned"),
                b"",
            ):
                late.write_bytes(bad)
                with (
                    self.subTest(data=bad[-48:]),
                    self.assertRaisesRegex(
                        RuntimeError,
                        "482-late",
                    ),
                ):
                    verify_images(images)
