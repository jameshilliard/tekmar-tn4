"""Rebuild the distributable firmware from the checked-out public submodule."""

import argparse
import os
import re
import struct
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "firmware"
PACKAGE = ROOT / "src" / "tekmar_tn4"
# Independent release contract: a filename alone must never select a board.
PACKAGED_TARGETS = {"482-early": (482, 1), "482-late": (482, 2), "485": (485, 1)}


def verify_images(images: dict[str, Path], revision: str | None = None) -> None:
    if images.keys() != PACKAGED_TARGETS.keys():
        msg = "distribution must contain exactly the supported firmware targets"
        raise RuntimeError(msg)
    for name, (model, profile) in PACKAGED_TARGETS.items():
        data = images[name].read_bytes()
        stamp = data[0x110C:0x1134]
        if (
            data[0x100:0x10C] != struct.pack("<8sHH", b"TN4BOOT1", model, profile)
            or data[0x1100:0x110C] != struct.pack("<8sHH", b"TEKMARFW", model, profile)
            or not re.fullmatch(rb"[0-9a-f]{40}", stamp)
            or (revision is not None and stamp.decode("ascii") != revision)
        ):
            msg = f"{name} image has the wrong target or revision"
            raise RuntimeError(msg)
        revision = stamp.decode("ascii")


def git(*args: str) -> str:
    return subprocess.check_output(  # noqa: S603
        ["git", *args],  # noqa: S607
        cwd=SOURCE,
        text=True,
    ).strip()


def sync_gateway_abi(tools: Path, package: Path, *, check: bool) -> None:
    """Share only the ABI used by the standalone board tools and image build."""
    for name in ("bridge_diagnostics.py", "firmware_info.py"):
        origin, path = tools / name, package / f"_{name}"
        data = origin.read_bytes()
        if path.is_file() and path.read_bytes() == data:
            continue
        if check:
            msg = f"Stale bundled file: {path.relative_to(package)}"
            raise RuntimeError(msg)
        path.write_bytes(data)


def main() -> None:
    """Synchronize the gateway ABI; the sdist hook builds the binaries."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        sync_gateway_abi(SOURCE / "tools", PACKAGE, check=args.check)
    except RuntimeError as err:
        parser.exit(1, f"{err}\n")


def build_images() -> dict[str, Path]:
    if not (SOURCE / ".git").exists() or git("status", "--porcelain"):
        msg = "An initialized, clean firmware submodule is required to build the sdist"
        raise RuntimeError(msg)
    revision = git("rev-parse", "HEAD")
    gitlink = subprocess.check_output(
        ["git", "ls-files", "--stage", "firmware"],  # noqa: S607
        cwd=ROOT,
        text=True,
    ).split()
    if gitlink[:2] != ["160000", revision]:
        msg = "Firmware checkout differs from the pinned submodule revision"
        raise RuntimeError(msg)
    sync_gateway_abi(SOURCE / "tools", PACKAGE, check=True)
    subprocess.run(
        ["make", "image"],  # noqa: S607
        cwd=SOURCE,
        check=True,
        env={**os.environ, "TEKMAR_BUILD_REVISION": revision},
    )
    images = {
        name: SOURCE / "target/images" / f"{name}.bin" for name in PACKAGED_TARGETS
    }
    verify_images(images, revision)
    return images


if __name__ == "__main__":
    main()
