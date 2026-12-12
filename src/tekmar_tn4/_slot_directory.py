"""Reconcile a stable-slot MCU directory and its concurrent UART deltas."""

from __future__ import annotations

from abc import ABC, abstractmethod
from enum import Enum
from typing import TYPE_CHECKING, Protocol

from ._directory_watch import checkpoints, next_generation
from .exceptions import ProtocolError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from .session import ReportSubscription


class CacheNotice(Enum):
    RESYNC = "resync"


class Versioned(Protocol):
    @property
    def generation(self) -> int: ...


class Slot(Versioned, Protocol):
    @property
    def slot(self) -> int: ...


class DirectoryStats(Versioned, Protocol):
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
    def decode_delta(body: bytes) -> R | CacheNotice: ...

    @abstractmethod
    async def set_reporting(self, *, enabled: bool) -> None: ...

    @staticmethod
    @abstractmethod
    def _snapshot_result(stats: S, generation: int, rows: tuple[R, ...]) -> P: ...

    async def _snapshot(self, reports: ReportSubscription) -> P | None:
        start = await self.stats()
        rows = {row.slot: row async for row in self.rows()}
        end = await self.stats()
        if not end.reporting:
            await self.set_reporting(enabled=True)
            return None
        # Redo a walk crossing a reset or wrap before ordering its deltas.
        if end.generation < start.generation:
            return None
        gen = start.generation
        for packet in reports.drain():
            delta = self.decode_delta(packet.extra)
            if isinstance(delta, CacheNotice):
                return None
            if delta.generation <= start.generation:
                continue
            if delta.generation != gen + 1:
                return None
            rows[delta.slot] = delta
            gen = delta.generation
        if gen < end.generation or (gen == end.generation and len(rows) != end.used):
            return None
        return self._snapshot_result(end, gen, tuple(rows.values()))

    async def follow(self, reports: ReportSubscription) -> AsyncGenerator[P | R]:
        """Consume only this method's Reports from a pre-registered subscription."""
        await self.set_reporting(enabled=True)
        while True:
            snapshot = await self._snapshot(reports)
            if snapshot is None:
                continue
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
                if isinstance(
                    delta,
                    CacheNotice,
                ) or delta.generation != next_generation(gen):
                    break
                gen = delta.generation
                yield delta
            else:
                return
