"""Shared tRPC management methods and Normal-mode client announcements."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from struct import Struct
from typing import Self

MODE_METHOD = 0x544BF002
ENTER_UPDATE_METHOD = 0x544BF005
CLIENT_PRESENCE_METHOD = 0x544BF01A
UPDATE_SESSION_METHOD = 0x544BF01B
ADD_SUBSCRIPTION = 1 << 7
_UPDATE = Struct("<BQ")
_HEADER = Struct("<BBQ3s")
MAX_VERSION = 19
_PORTS = 0x1F
_GATEWAY = 1 << 5
_STREAM_FLAGS = 0x1F
_STREAM_BYTES = 3
_STATE_BYTES = 2 * _STREAM_BYTES


@dataclass(frozen=True, slots=True, kw_only=True)
class Subscriptions:
    """Normal streams. Port n is bit n; gateway errors use bit 5."""

    reporting: bool = False
    block_cache: bool = False
    status_cache: bool = False
    presence: bool = False
    setbacks: bool = False
    trace_mask: int = 0
    error_mask: int = 0

    def __post_init__(self) -> None:
        if self.trace_mask & ~_PORTS or self.error_mask & ~(_PORTS | _GATEWAY):
            msg = "invalid Normal subscription mask"
            raise ValueError(msg)

    def __or__(self, other: Subscriptions) -> Subscriptions:
        return Subscriptions(
            reporting=self.reporting or other.reporting,
            block_cache=self.block_cache or other.block_cache,
            status_cache=self.status_cache or other.status_cache,
            presence=self.presence or other.presence,
            setbacks=self.setbacks or other.setbacks,
            trace_mask=self.trace_mask | other.trace_mask,
            error_mask=self.error_mask | other.error_mask,
        )

    def encode(self) -> bytes:
        flags = (
            self.reporting
            | self.block_cache << 1
            | self.status_cache << 2
            | self.presence << 3
            | self.setbacks << 4
        )
        return bytes((flags, self.trace_mask, self.error_mask))

    @classmethod
    def decode(cls, payload: bytes) -> Self | None:
        if len(payload) != _STREAM_BYTES:
            return None
        flags, trace, errors = payload
        if flags & ~_STREAM_FLAGS or trace & ~_PORTS or errors & ~(_PORTS | _GATEWAY):
            return None
        return cls(
            reporting=bool(flags & 1),
            block_cache=bool(flags & 2),
            status_cache=bool(flags & 4),
            presence=bool(flags & 8),
            setbacks=bool(flags & 16),
            trace_mask=trace,
            error_mask=errors,
        )


@dataclass(frozen=True, slots=True)
class SubscriptionState:
    """Atomic MCU snapshot, including claims from clients not yet heard locally."""

    active: Subscriptions
    required: Subscriptions

    @classmethod
    def decode(cls, payload: bytes) -> Self | None:
        if len(payload) != _STATE_BYTES:
            return None
        active = Subscriptions.decode(payload[:_STREAM_BYTES])
        required = Subscriptions.decode(payload[_STREAM_BYTES:])
        if active is None or required is None:
            return None
        return cls(active, required)


class ClientRole(IntEnum):
    PYTHON = 1
    DASHBOARD = 2
    CLI = 3


class AnnouncementKind(IntEnum):
    JOIN = 1
    PRESENT = 2
    LEAVE = 3


class UpdatePhase(IntEnum):
    ACQUIRE = 1
    COMPLETE = 2
    BUSY = 3


@dataclass(frozen=True, slots=True)
class UpdateSession:
    """An atomic ROM handoff or a post-verification completion notice."""

    phase: UpdatePhase
    owner: int

    def encode(self) -> bytes:
        return _UPDATE.pack(self.phase, self.owner)

    @classmethod
    def decode(cls, payload: bytes) -> Self | None:
        if len(payload) != _UPDATE.size:
            return None
        phase, owner = _UPDATE.unpack(payload)
        if not owner or phase not in UpdatePhase:
            return None
        return cls(UpdatePhase(phase), owner)


@dataclass(frozen=True, slots=True)
class Announcement:
    kind: AnnouncementKind
    role: int
    session_id: int
    version: str
    wants: Subscriptions = Subscriptions()

    def encode(self) -> bytes:
        return _HEADER.pack(
            self.kind,
            self.role,
            self.session_id,
            self.wants.encode(),
        ) + self.version.encode("ascii")

    @classmethod
    def decode(cls, data: bytes) -> Self | None:
        if not _HEADER.size < len(data) <= _HEADER.size + MAX_VERSION:
            return None
        kind, role, session_id, streams = _HEADER.unpack_from(data)
        wants = Subscriptions.decode(streams)
        version = data[_HEADER.size :]
        if (
            kind not in AnnouncementKind
            or not role
            or not session_id
            or wants is None
            or (kind == AnnouncementKind.LEAVE and wants != Subscriptions())
            or not version.isascii()
            or not version.decode("ascii").isprintable()
            or b" " in version
        ):
            return None
        return cls(
            AnnouncementKind(kind),
            role,
            session_id,
            version.decode("ascii"),
            wants,
        )
