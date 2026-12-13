"""Reconcile a stable-slot MCU directory and its concurrent UART deltas."""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from struct import Struct
from typing import TYPE_CHECKING, Protocol

from ._directory_watch import checkpoints, next_generation
from .exceptions import ProtocolError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from .session import ReportSubscription


class CacheNotice(Enum):
    RESYNC = "resync"


_REMOVAL = Struct("<BHI")
_REMOVE_TAG = 4
_RESYNC_DELAY = 0.25


@dataclass(frozen=True, slots=True)
class CacheRemoval:
    """Retire the current occupant of a single slot in this directory."""

    slot: int
    generation: int

    @classmethod
    def decode(cls, body: bytes, max_slot: int) -> CacheRemoval | None:
        if not body or body[0] != _REMOVE_TAG:
            return None
        if len(body) != _REMOVAL.size:
            msg = "invalid cache removal length"
            raise ProtocolError(msg)
        _, slot, generation = _REMOVAL.unpack(body)
        if slot > max_slot:
            msg = "invalid retired cache slot"
            raise ProtocolError(msg)
        return cls(slot, generation)


class Versioned(Protocol):
    @property
    def generation(self) -> int: ...


class Slot(Versioned, Protocol):
    @property
    def slot(self) -> int: ...


class DirectoryStats(Versioned, Protocol):
    @property
    def capacity(self) -> int: ...

    @property
    def used(self) -> int: ...

    @property
    def reporting(self) -> bool: ...


class SlotDirectory[R: Slot, S: DirectoryStats, P: Versioned](ABC):
    @abstractmethod
    async def stats(self) -> S: ...

    @abstractmethod
    def rows(self) -> AsyncIterator[R]: ...

    @staticmethod
    @abstractmethod
    def decode_delta(body: bytes) -> R | CacheRemoval | CacheNotice: ...

    @abstractmethod
    async def set_reporting(self, *, enabled: bool) -> None: ...

    @staticmethod
    @abstractmethod
    def _snapshot_result(stats: S, generation: int, rows: tuple[R, ...]) -> P: ...

    async def _snapshot(self, reports: ReportSubscription) -> tuple[P, int] | None:
        start = await self.stats()
        gen = start.generation
        slots: dict[int, R | CacheRemoval] = {}

        def reconcile() -> bool:
            nonlocal gen
            for packet in reports.drain():
                try:
                    delta = self.decode_delta(packet.extra)
                except ProtocolError:
                    return False
                if isinstance(delta, CacheNotice) or delta.slot >= start.capacity:
                    return False
                if delta.generation <= start.generation:
                    continue
                if delta.generation != gen + 1:
                    return False
                slots[delta.slot] = delta
                gen = delta.generation
            return True

        # Drain between UART requests. A removal must shadow even an old row
        # still in flight. Memory grows with occupied slots, not event count.
        async for row in self.rows():
            if row.slot >= start.capacity or not reconcile():
                return None
            slots.setdefault(row.slot, row)
        end = await self.stats()
        if not end.reporting:
            await self.set_reporting(enabled=True)
            return None
        if (
            start.capacity != end.capacity
            or end.generation < start.generation
            or not reconcile()
            or gen < end.generation
        ):
            return None
        rows = tuple(r for r in slots.values() if not isinstance(r, CacheRemoval))
        if gen == end.generation and len(rows) != end.used:
            return None
        return self._snapshot_result(end, gen, rows), end.capacity

    async def follow(
        self,
        reports: ReportSubscription,
    ) -> AsyncGenerator[P | R | CacheRemoval]:
        """Consume only this method's Reports from a pre-registered subscription."""
        await self.set_reporting(enabled=True)
        while True:
            result = await self._snapshot(reports)
            if result is None:
                # Coalesce bursts of resets instead of repeatedly walking the UART.
                await asyncio.sleep(_RESYNC_DELAY)
                continue
            snapshot, capacity = result
            yield snapshot
            gen = snapshot.generation
            async for packet in checkpoints(reports):
                if packet is None:
                    stats = await self.stats()
                    if not stats.reporting:
                        await self.set_reporting(enabled=True)
                        break
                    if stats.generation != gen:
                        break
                    continue
                try:
                    delta = self.decode_delta(packet.extra)
                except ProtocolError:
                    break
                if (
                    isinstance(delta, CacheNotice)
                    or delta.slot >= capacity
                    or delta.generation != next_generation(gen)
                ):
                    break
                gen = delta.generation
                yield delta
            else:
                return
