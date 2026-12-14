"""Last observed operating state in Normal-mode MCU RAM, not a capture or readback."""

from __future__ import annotations

from dataclasses import dataclass, replace
from struct import Struct
from typing import TYPE_CHECKING

from ._slot_directory import CacheNotice, CacheRemoval, SlotDirectory
from .constants import TN4_PORTS
from .devices.state import Tn4Path
from .exceptions import ProtocolError
from .protocol.tn4.message import Tn4Message
from .protocol.tn4.payloads.io import IO_CHANGE, IO_REPLY, IoReport
from .protocol.tn4.payloads.line import ACCESS_STATUS, GatewayAccess, LineReportKind
from .protocol.tn4.payloads.observations import TruncatedPayload
from .protocol.tn4.payloads.snowmelt import SNOW_REPORT, SnowmeltAddress
from .protocol.tn4.payloads.water import BOILER_MAXIMUM, MASTER_PRESENT, WATER_CYCLE
from .protocol.tn4.queries import StatusRequest

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

NORMAL_STATUS_CACHE_METHOD = 0x544BF019
_STATS = Struct("<BHH4IBHHIH7H")
_CURSOR = Struct("<BH")
_ROW = Struct("<BHIIBBBBH")
_IO_SUFFIX = Struct("<B6s")
_CAPTURE_GAP = 1
_IO_METADATA = 2
_PREDATES_RETURN = 4
_ROW_TAG = 1
_RESYNC = b"\x03"
_MAX_NODE = 31
_MAX_PAYLOAD = 63
_MAX_SLOT = 0xFFFE
_PAIR_BYTES = 5
_MASTER_LOOP_SLOTS = 8
_REPORT_IDS = frozenset(k.reply_id for k in StatusRequest) | {
    IO_CHANGE,
    LineReportKind.NETWORK_LOCK,
    LineReportKind.SCENE,
    BOILER_MAXIMUM,
    WATER_CYCLE,
    0x173,
    0x20F,
    0x22F,
    0x23F,
    0x24F,
    0x25F,
    0x26F,
    0x2F7,
    0x303,
    0x347,
    0x34F,
    0x363,
    0x367,
    0x36A,
    0x36F,
    0x377,
    0x393,
    0x394,
    0x3C7,
    0x3CE,
    0x3CF,
    0x3D7,
}


@dataclass(frozen=True, slots=True)
class StatusFamilyCounts:
    """Occupied slots by report family; snowmelt counts individual keys."""

    snowmelt: int
    io: int
    air: int
    demand: int
    plant: int
    line: int
    other: int


@dataclass(frozen=True, slots=True)
class StatusCacheStats:
    capacity: int
    used: int
    generation: int
    uptime_seconds: int
    missed_reports: int
    completed_probes: int
    reporting: bool
    payload_capacity: int
    payload_used: int
    evictions: int
    arena_capacity: int
    families: StatusFamilyCounts


@dataclass(frozen=True, slots=True)
class CachedStatus:
    slot: int
    generation: int
    observed_seconds: int
    capture_gap: bool
    path: Tn4Path
    message: Tn4Message
    io_report: IoReport | None = None
    predates_return: bool = False

    @property
    def decoded(self) -> dict[str, str | int | float]:
        """Include retained I/O labels without changing the latest peer message."""
        fields = self.message.decoded
        if self.io_report is not None:
            fields.update(self.io_report.fields())
        return fields


@dataclass(frozen=True, slots=True)
class StatusSnapshot:
    generation: int
    uptime_seconds: int
    rows: tuple[CachedStatus, ...]


def _row(data: bytes) -> CachedStatus:
    payload = data[_ROW.size :]
    if len(data) < _ROW.size or len(payload) > _MAX_PAYLOAD:
        msg = "invalid operating status row size"
        raise ProtocolError(msg)
    tag, slot, gen, at, flags, port, subnet, node, mid = _ROW.unpack_from(data)
    if (
        tag != _ROW_TAG
        or slot > _MAX_SLOT
        or flags & ~(_CAPTURE_GAP | _IO_METADATA | _PREDATES_RETURN)
        or port not in TN4_PORTS
        or node > _MAX_NODE
        or mid not in _REPORT_IDS
        or (not payload and mid != MASTER_PRESENT)
        or (mid == MASTER_PRESENT and len(payload) > _MASTER_LOOP_SLOTS)
        or (mid == ACCESS_STATUS and GatewayAccess(payload[0]).request)
    ):
        msg = "invalid operating status row"
        raise ProtocolError(msg)
    path = Tn4Path(port, subnet, node)
    has_metadata = bool(flags & _IO_METADATA)
    wire = payload[: -_IO_SUFFIX.size] if has_metadata else payload
    message = Tn4Message(mid, path.address, wire)
    channel = message.report_as(IoReport)
    if has_metadata:
        if mid not in (IO_CHANGE, IO_REPLY) or channel is None:
            msg = "invalid cached I/O metadata"
            raise ProtocolError(msg)
        count, label = _IO_SUFFIX.unpack(payload[-_IO_SUFFIX.size :])
        channel = replace(channel, count=count, label=label)
    if isinstance(message.observation, TruncatedPayload) or (
        mid == SNOW_REPORT
        and (
            len(payload) != _PAIR_BYTES
            or payload[1] != 1
            or SnowmeltAddress.from_report(payload[0]) is None
        )
    ):
        msg = "invalid cached operating payload"
        raise ProtocolError(msg)
    return CachedStatus(
        slot,
        gen,
        at,
        bool(flags & _CAPTURE_GAP),
        path,
        message,
        channel,
        predates_return=bool(flags & _PREDATES_RETURN),
    )


class StatusCache(SlotDirectory[CachedStatus, StatusCacheStats, StatusSnapshot]):
    """Inspect a live directory without enabling trace or sending on tN4."""

    def __init__(
        self,
        request: Callable[[bytes], Awaitable[bytes]],
        update: Callable[[bytes], Awaitable[bytes]],
    ) -> None:
        self._request = request
        self._update = update

    async def stats(self) -> StatusCacheStats:
        body = await self._request(b"")
        if len(body) != _STATS.size:
            msg = "invalid operating status directory size"
            raise ProtocolError(msg)
        (
            tag,
            cap,
            used,
            gen,
            now,
            missed,
            probes,
            on,
            pool,
            size,
            evictions,
            arena,
            *counts,
        ) = _STATS.unpack(body)
        if (
            tag
            or not cap
            or used > cap
            or on not in (0, 1)
            or (used > 0 and not size)
            or size > pool
            or pool > arena
            or not arena
            or sum(counts) != used
        ):
            msg = "invalid operating status directory"
            raise ProtocolError(msg)
        return StatusCacheStats(
            cap,
            used,
            gen,
            now,
            missed,
            probes,
            bool(on),
            pool,
            size,
            evictions,
            arena,
            StatusFamilyCounts(*counts),
        )

    async def rows(self) -> AsyncIterator[CachedStatus]:
        cursor = 0
        while True:
            request = _CURSOR.pack(_ROW_TAG, cursor)
            body = await self._request(request)
            if not body.startswith(request):
                msg = "operating status reply did not echo the cursor"
                raise ProtocolError(msg)
            if body == request:
                return
            row = _row(request[:1] + body[len(request) :])
            if row.slot < cursor:
                msg = "operating status cursor did not advance"
                raise ProtocolError(msg)
            yield row
            cursor = row.slot + 1

    async def set_reporting(self, *, enabled: bool) -> None:
        body = bytes([enabled])
        if await self._update(body) != body:
            msg = "operating status subscription was not acknowledged"
            raise ProtocolError(msg)

    @staticmethod
    def decode_delta(body: bytes) -> CachedStatus | CacheRemoval | CacheNotice:
        if body == _RESYNC:
            return CacheNotice.RESYNC
        return CacheRemoval.decode(body, _MAX_SLOT) or _row(body)

    @staticmethod
    def _snapshot_result(
        stats: StatusCacheStats,
        generation: int,
        rows: tuple[CachedStatus, ...],
    ) -> StatusSnapshot:
        return StatusSnapshot(generation, stats.uptime_seconds, rows)
