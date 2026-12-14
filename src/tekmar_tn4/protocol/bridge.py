"""Shared tRPC management methods and Normal-mode client announcements."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from struct import Struct
from typing import Self

MODE_METHOD = 0x544BF002
ENTER_UPDATE_METHOD = 0x544BF005
CLIENT_PRESENCE_METHOD = 0x544BF01A
_HEADER = Struct("<BBQ")
MAX_VERSION = 22


class ClientRole(IntEnum):
    PYTHON = 1
    DASHBOARD = 2
    CLI = 3


class AnnouncementKind(IntEnum):
    JOIN = 1
    PRESENT = 2
    LEAVE = 3


@dataclass(frozen=True, slots=True)
class Announcement:
    kind: AnnouncementKind
    role: int
    session_id: int
    version: str

    def encode(self) -> bytes:
        return _HEADER.pack(
            self.kind,
            self.role,
            self.session_id,
        ) + self.version.encode("ascii")

    @classmethod
    def decode(cls, data: bytes) -> Self | None:
        if not _HEADER.size < len(data) <= _HEADER.size + MAX_VERSION:
            return None
        kind, role, session_id = _HEADER.unpack_from(data)
        version = data[_HEADER.size :]
        if (
            kind not in AnnouncementKind
            or not role
            or not session_id
            or not version.isascii()
            or not version.decode("ascii").isprintable()
            or b" " in version
        ):
            return None
        return cls(AnnouncementKind(kind), role, session_id, version.decode("ascii"))
