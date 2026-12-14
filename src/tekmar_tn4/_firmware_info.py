"""Image identity shared by ROM ISP reads and FirmwareBuild replies."""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from enum import Enum
from hashlib import sha256
from struct import Struct

RECOVERY_SIZE = 4096
RECOVERY_OFFSET = 0x100
RECOVERY_MAGIC = b"TN4BOOT1"
RECOVERY_RECORD = Struct("<8sHH")
IMAGE_LENGTH_OFFSET = RECOVERY_SIZE + 64
FIRMWARE_INFO_OFFSET = RECOVERY_SIZE + RECOVERY_OFFSET
FIRMWARE_INFO = Struct("<8sHH40s")
FIRMWARE_MAGIC = b"TEKMARFW"
_UNVERSIONED = b"unversioned".ljust(40, b"\0")
INSPECTOR_FOOTER = Struct("<8sI32s")
INSPECTOR_MAGIC = b"TN4IMG01"
INSPECTOR_CAPACITY = 8192

RECOVERY_SEAL = RECOVERY_SIZE - sha256().digest_size
_VECTOR_INSTRUCTION = 0xE59FF018  # ARM ldr pc, [pc, #24]
_CHECKSUM_SLOT = 5


def check_flash_layout(image: bytes, target: tuple[int, int], app_end: int) -> None:
    """Check the fixed reset entry, IRQ forwarding and relocated application."""
    base = RECOVERY_SIZE
    text = base + 0x200
    table = Struct("<16I")
    if (
        app_end <= text
        or app_end > len(image)
        or len(image) % 4
        or image[0x1FC:0x200] != b"\xff" * 4
        or sha256(image[:RECOVERY_SEAL]).digest() != image[RECOVERY_SEAL:base]
        or RECOVERY_RECORD.unpack_from(image, RECOVERY_OFFSET)
        != (RECOVERY_MAGIC, *target)
        or Struct("<I").unpack_from(image, IMAGE_LENGTH_OFFSET) != (len(image),)
    ):
        msg = "invalid recovery sector, target or sealed length"
        raise ValueError(msg)
    for offset in (0, base):
        vectors = table.unpack_from(image, offset)
        if sum(vectors[:8]) & 0xFFFFFFFF or any(
            word != _VECTOR_INSTRUCTION
            for i, word in enumerate(vectors[:8])
            if i != _CHECKSUM_SLOT
        ):
            msg = "invalid ARM vector table"
            raise ValueError(msg)
        handlers = vectors[8:]
        if not offset:
            if handlers != (0x200, *range(base + 4, base + 32, 4)):
                msg = "invalid recovery vector forwarding"
                raise ValueError(msg)
        elif any(v % 4 or not text <= v < app_end for v in handlers):
            msg = "invalid application vector destination"
            raise ValueError(msg)


def inspection_code(image: bytes, *, carrier: bool = True) -> bytes:
    """Validate the entire package and extract the inspector from its carrier."""
    if len(image) >= INSPECTOR_FOOTER.size:
        magic, length, digest = INSPECTOR_FOOTER.unpack_from(
            image,
            len(image) - INSPECTOR_FOOTER.size,
        )
        end = len(image) - INSPECTOR_FOOTER.size
        if (
            magic == INSPECTOR_MAGIC
            and bool(length) == carrier
            and length <= INSPECTOR_CAPACITY
            and length % 4 == 0
            and end - length >= 0x200  # noqa: PLR2004
            and sha256(image[: -len(digest)]).digest() == digest
        ):
            return image[end - length : end]
    msg = "invalid bundled image checksum or ISP inspector"
    raise ValueError(msg)


class FirmwareTarget(Enum):
    """Supported board targets, distinct even for images built at the same revision."""

    EARLY_482 = (482, 1)
    LATE_482 = (482, 2)
    GATEWAY_485 = (485, 1)

    @property
    def slug(self) -> str:
        return {
            FirmwareTarget.EARLY_482: "482-early",
            FirmwareTarget.LATE_482: "482-late",
            FirmwareTarget.GATEWAY_485: "485",
        }[self]

    @property
    def ports(self) -> int:
        return 4 if self is FirmwareTarget.GATEWAY_485 else 5


TARGETS_BY_NAME = {target.slug: target for target in FirmwareTarget}


@dataclass(frozen=True, slots=True)
class FirmwareInfo:
    """The intended board, hardware profile and source revision of an image."""

    model: int
    profile: int
    revision: str | None

    @property
    def target(self) -> tuple[int, int]:
        return self.model, self.profile

    @classmethod
    def decode(cls, data: bytes) -> FirmwareInfo:
        if len(data) == FIRMWARE_INFO.size:
            magic, model, profile, text = FIRMWARE_INFO.unpack(data)
            if magic == FIRMWARE_MAGIC and model:
                if text == _UNVERSIONED:
                    return cls(model, profile, None)
                if re.fullmatch(rb"[0-9a-f]{40}", text):
                    return cls(model, profile, text.decode("ascii"))
        msg = "invalid TEKMARFW identity record"
        raise ValueError(msg)


if __name__ == "__main__":
    sys.stdout.write(" ".join(TARGETS_BY_NAME) + "\n")
