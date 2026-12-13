"""Normal-mode peer presence. Reads never transmit on the field bus."""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import IntEnum
from struct import Struct
from typing import TYPE_CHECKING

from ._directory_watch import checkpoints, next_generation
from .constants import TN4_PORTS
from .devices.state import Tn4Path
from .exceptions import ProtocolError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

    from .session import ReportSubscription

NORMAL_PRESENCE_METHOD = 0x544BF018
_STATS = Struct("<BHH5IB")
_CURSOR = Struct("<BH")
_ROW = Struct("<BBBBI")
_EVENT = Struct("<BII")
_SECONDS_MASK = 0xFFFFFFFF
_MAX_NODE = 0x1F
_PORT_MASK = sum(1 << port for port in TN4_PORTS)


class PresenceChange(IntEnum):
    NEW = 1
    RETURNED = 2
    RESYNC = 3


@dataclass(frozen=True, slots=True)
class PresenceStats:
    capacity: int
    used: int
    generation: int
    uptime_seconds: int
    untracked_rx: int
    cache_evictions: int
    evicted_rows: int
    reporting: bool


@dataclass(frozen=True, slots=True)
class DevicePresence:
    path: Tn4Path
    ports: frozenset[int]
    last_heard_seconds: int

    @property
    def routes(self) -> frozenset[Tn4Path]:
        """Physical addresses of this peer, including confirmed alternate paths."""
        return frozenset(
            Tn4Path(p, self.path.subnet, self.path.node) for p in self.ports
        )

    def age_at(self, uptime_seconds: int) -> int:
        """Seconds since actual peer RX, relative to this gateway boot."""
        return (uptime_seconds - self.last_heard_seconds) & _SECONDS_MASK


@dataclass(frozen=True, slots=True)
class PresenceSnapshot:
    """Current membership and routes lost since the last delivered view."""

    stats: PresenceStats
    devices: tuple[DevicePresence, ...]
    retired_paths: frozenset[Tn4Path] = frozenset()


@dataclass(frozen=True, slots=True)
class PresenceEvent:
    change: PresenceChange
    generation: int
    uptime_seconds: int
    device: DevicePresence


def _device(body: bytes) -> DevicePresence:
    if len(body) != _ROW.size:
        msg = "invalid presence row size"
        raise ProtocolError(msg)
    port, subnet, node, mask, heard = _ROW.unpack(body)
    if (
        port not in TN4_PORTS
        or not 1 <= node <= _MAX_NODE
        or mask & ~_PORT_MASK
        or not mask & (1 << port)
    ):
        msg = "invalid presence route"
        raise ProtocolError(msg)
    return DevicePresence(
        Tn4Path(port, subnet, node),
        frozenset(p for p in TN4_PORTS if mask & (1 << p)),
        heard,
    )


class DeviceDirectory:
    def __init__(
        self,
        request: Callable[[bytes], Awaitable[bytes]],
        update: Callable[[bytes], Awaitable[bytes]],
    ) -> None:
        self._request = request
        self._update = update

    async def stats(self) -> PresenceStats:
        body = await self._request(b"")
        if len(body) != _STATS.size:
            msg = "invalid presence directory size"
            raise ProtocolError(msg)
        tag, cap, used, gen, now, miss, evictions, rows, on = _STATS.unpack(body)
        if tag or not cap or used > cap or on not in (0, 1):
            msg = "invalid presence directory"
            raise ProtocolError(msg)
        return PresenceStats(cap, used, gen, now, miss, evictions, rows, bool(on))

    async def snapshot(self) -> PresenceSnapshot:
        """Read one consistent membership generation, without enabling reports."""
        while True:
            start = await self.stats()
            rows = []
            for index in range(start.used):
                cursor = _CURSOR.pack(1, index)
                body = await self._request(cursor)
                if not body.startswith(cursor):
                    msg = "presence row did not echo its cursor"
                    raise ProtocolError(msg)
                if body == cursor:
                    break
                rows.append(_device(body[len(cursor) :]))
            end = await self.stats()
            if start.generation != end.generation:
                continue
            if len(rows) != end.used or len({r.path for r in rows}) != end.used:
                msg = "inconsistent presence directory"
                raise ProtocolError(msg)
            return PresenceSnapshot(end, tuple(rows))

    @staticmethod
    def decode_event(body: bytes) -> PresenceEvent | None:
        if len(body) < _EVENT.size:
            msg = "short presence report"
            raise ProtocolError(msg)
        kind, gen, now = _EVENT.unpack_from(body)
        try:
            change = PresenceChange(kind)
        except ValueError as err:
            msg = "unknown presence change"
            raise ProtocolError(msg) from err
        if change is PresenceChange.RESYNC:
            if len(body) != _EVENT.size:
                msg = "invalid presence reset"
                raise ProtocolError(msg)
            return None
        return PresenceEvent(change, gen, now, _device(body[_EVENT.size :]))

    async def _enable(self) -> None:
        if await self._update(b"\x01") != b"\x01":
            msg = "presence subscription was not acknowledged"
            raise ProtocolError(msg)

    async def follow(
        self,
        reports: ReportSubscription,
        *,
        known: set[Tn4Path] | None = None,
    ) -> AsyncGenerator[PresenceSnapshot | PresenceEvent]:
        """Report removals on a consistent resync, even after a lost notification."""
        await self._enable()
        if known is None:
            known = set()
        while True:
            snapshot = await self.snapshot()
            if not snapshot.stats.reporting:
                await self._enable()
                continue
            current = {path for peer in snapshot.devices for path in peer.routes}
            retired = frozenset(known - current)
            known.clear()
            known.update(current)
            yield replace(snapshot, retired_paths=retired)
            gen = snapshot.stats.generation
            async for packet in checkpoints(reports):
                if packet is None:
                    stats = await self.stats()
                    if not stats.reporting:
                        await self._enable()
                        break
                    if stats.generation != gen:
                        break
                    continue
                try:
                    event = self.decode_event(packet.extra)
                except ProtocolError:
                    break
                if event is None:
                    break
                if event.generation == gen:
                    continue
                if event.generation != next_generation(gen):
                    break
                known.update(event.device.routes)
                yield event
                gen = event.generation
            else:
                return
