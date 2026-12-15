"""Read the Normal-mode MCU cache without issuing requests on the field bus."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from struct import Struct
from typing import TYPE_CHECKING, Literal

from ._slot_directory import CacheNotice, CacheRemoval, SlotDirectory
from .constants import TN4_PORTS
from .devices.state import Tn4Path
from .exceptions import ProtocolError
from .protocol.tn4.message import Tn4Message
from .protocol.tn4.payloads.codec import Reader
from .protocol.tn4.payloads.layouts import (
    BLOCK_SELECTORS,
    RELAY_STATUS,
    LinkCounterBlock,
)
from .protocol.tn4.payloads.observations import (
    BLOCK_REPORT,
    BlockSlots,
    IdentityBlock,
    read_block,
)
from .protocol.tn4.payloads.sensors import ROOM_STATS
from .protocol.tn4.payloads.writes import NativeField, WritableBlock

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

_STATS = Struct("<BHH3IBHHBB")
_CURSOR = Struct("<BH")
_ROW = Struct("<BHIBBB")
_AUDIT = Struct("<BIIBBBHBB8s8s")
_MAX_NODE = 0x1F
_MIN_PAYLOAD = 3
_MAX_PAYLOAD = 63
_MAX_CURSOR = 0xFFFF


class _Kind(IntEnum):
    STATS = 0
    ROW = 1
    AUDIT = 2
    RESYNC = 3


@dataclass(frozen=True, slots=True)
class BlockCacheStats:
    capacity: int
    used: int
    generation: int
    missed_reports: int
    read_discoveries: int
    history_capacity: int
    payload_capacity: int
    payload_used: int
    alias_groups: int
    reporting: bool


@dataclass(frozen=True, slots=True)
class CachedBlock:
    """An observed block payload, not a newly received or timestamped tN4 frame."""

    slot: int
    generation: int
    path: Tn4Path
    payload: bytes
    slots: BlockSlots

    @property
    def message(self) -> Tn4Message:
        """Decode the application payload; wire priority and timing are not stored."""
        return Tn4Message(BLOCK_REPORT, self.path.address, self.payload)


@dataclass(frozen=True, slots=True)
class BlockCacheSnapshot:
    """Replace prior state, including entries that no longer exist."""

    generation: int
    rows: tuple[CachedBlock, ...]


@dataclass(frozen=True, slots=True)
class SlotChange:
    slot: int
    before: int
    after: int


@dataclass(frozen=True, slots=True)
class ReadDiscoveredChange:
    """A read found different supported bytes; not proof of a silent setting edit."""

    sequence: int
    gateway_ms: int
    path: Tn4Path
    block_id: int
    selector: int | None
    changes: tuple[SlotChange, ...]

    @property
    def category(self) -> Literal["telemetry", "setting_candidate", "other"]:
        """Classify by block purpose, not the cause or timing of the change."""
        block = self.block_id
        if ROOM_STATS <= block <= RELAY_STATUS or block in LinkCounterBlock:
            return "telemetry"
        if block not in WritableBlock:
            return "other"
        # Runtime counters also have writers (for resetting the hours).
        if WritableBlock(block).fields == (NativeField.HOURS,):
            return "telemetry"
        return "setting_candidate"


def _path(port: int, subnet: int, node: int) -> Tn4Path:
    if port not in TN4_PORTS or node > _MAX_NODE:
        msg = "invalid block cache route"
        raise ProtocolError(msg)
    return Tn4Path(port, subnet, node)


def _row(body: bytes) -> CachedBlock:
    payload = body[_ROW.size :]
    if not _MIN_PAYLOAD <= len(payload) <= _MAX_PAYLOAD or body[0] != _Kind.ROW:
        msg = "invalid cached block row"
        raise ProtocolError(msg)
    _, index, generation, port, subnet, node = _ROW.unpack_from(body)
    decoded = read_block(Reader(payload))
    slots = decoded.slots if isinstance(decoded, IdentityBlock) else decoded
    if not isinstance(slots, BlockSlots) or not slots.header.identifiable:
        msg = "invalid cached block payload or selector"
        raise ProtocolError(msg)
    return CachedBlock(index, generation, _path(port, subnet, node), payload, slots)


def _change(body: bytes) -> ReadDiscoveredChange:
    if len(body) != _AUDIT.size or body[0] != _Kind.AUDIT:
        msg = "invalid read-discovered change"
        raise ProtocolError(msg)
    _, seq, ms, port, subnet, node, block, instance, mask, old, new = _AUDIT.unpack(
        body,
    )
    spec = BLOCK_SELECTORS.get(block)
    changes = tuple(
        SlotChange(i, a, b)
        for i, (a, b) in enumerate(zip(old, new, strict=True))
        if mask & (1 << i)
    )
    if (
        not seq
        or not changes
        or instance & ~(spec.mask if spec else 0)
        or any(c.before == c.after for c in changes)
    ):
        msg = "invalid change sequence, selector or changed slots"
        raise ProtocolError(msg)
    return ReadDiscoveredChange(
        seq,
        ms,
        _path(port, subnet, node),
        block,
        instance if spec else None,
        changes,
    )


class BlockCache(SlotDirectory[CachedBlock, BlockCacheStats, BlockCacheSnapshot]):
    """Inspect gateway-owned observations. Reading does not enable reporting."""

    def __init__(
        self,
        request: Callable[[bytes], Awaitable[bytes]],
        update: Callable[[bytes], Awaitable[bytes]],
    ) -> None:
        self._request = request
        self._update = update

    async def stats(self) -> BlockCacheStats:
        body = await self._request(b"")
        if len(body) != _STATS.size or body[0] != _Kind.STATS:
            msg = "invalid block cache directory"
            raise ProtocolError(msg)
        _, capacity, used, gen, misses, finds, history, pool, size, groups, on = (
            _STATS.unpack(body)
        )
        if (
            not capacity
            or used > capacity
            or not history
            or size > pool
            or on not in (0, 1)
        ):
            msg = "invalid block cache capacity or reporting state"
            raise ProtocolError(msg)
        return BlockCacheStats(
            capacity,
            used,
            gen,
            misses,
            finds,
            history,
            pool,
            size,
            groups,
            bool(on),
        )

    async def _record(self, query: bytes) -> bytes:
        reply = await self._request(query)
        if not reply.startswith(query):
            msg = "block cache reply did not echo the requested position"
            raise ProtocolError(msg)
        return query[:1] + reply[len(query) :]

    async def rows(self) -> AsyncIterator[CachedBlock]:
        """Walk occupied slots; a live walk is not an atomic multi-row snapshot."""
        cursor = 0
        while True:
            body = await self._record(_CURSOR.pack(_Kind.ROW, cursor))
            if body == bytes([_Kind.ROW]):
                return
            row = _row(body)
            if not cursor <= row.slot < _MAX_CURSOR:
                msg = "block cache cursor did not advance"
                raise ProtocolError(msg)
            yield row
            cursor = row.slot + 1

    async def changes(self) -> AsyncIterator[ReadDiscoveredChange]:
        """Newest retained evidence first; skip repeats if the ring turns mid-walk."""
        stats = await self.stats()
        previous = stats.read_discoveries + 1
        for age in range(min(stats.history_capacity, stats.read_discoveries)):
            body = await self._record(bytes([_Kind.AUDIT, age]))
            if body == bytes([_Kind.AUDIT]):
                return
            change = _change(body)
            if change.sequence < previous:
                previous = change.sequence
                yield change

    async def set_reporting(self, *, enabled: bool) -> None:
        """Set the shared UART subscription. Do not disable it for other clients."""
        data = bytes([enabled])
        if await self._update(data) != data:
            msg = "block cache subscription was not acknowledged"
            raise ProtocolError(msg)

    @staticmethod
    def decode_delta(body: bytes) -> CachedBlock | CacheRemoval | CacheNotice:
        """Decode a NormalBlockCache tRPC Report, preserving unknown block bytes."""
        if body == bytes([_Kind.RESYNC]):
            return CacheNotice.RESYNC
        return CacheRemoval.decode(body, _MAX_CURSOR - 1) or _row(body)

    @staticmethod
    def _snapshot_result(
        _stats: BlockCacheStats,
        generation: int,
        rows: tuple[CachedBlock, ...],
    ) -> BlockCacheSnapshot:
        return BlockCacheSnapshot(generation, rows)
