"""Project the two Normal-mode directories into one read-only device view."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._slot_directory import CacheRemoval
from .block_cache import BlockCacheSnapshot, CachedBlock
from .devices.state import Tn4Path, Tn4State
from .protocol.tn4.message import Tn4Frame
from .protocol.tn4.payloads.climate import AIR_MASTER, AIR_MEMBER
from .protocol.tn4.payloads.products import INSTANCE_AVAILABILITY
from .status_cache import CachedStatus, StatusSnapshot

if TYPE_CHECKING:
    from collections.abc import Mapping

_U32 = 0xFFFF_FFFF


def _replace[R: (CachedBlock, CachedStatus)](
    slots: dict[int, R],
    event: tuple[R, ...] | R | CacheRemoval,
) -> set[Tn4Path]:
    if isinstance(event, tuple):
        paths = {row.path for row in slots.values()}
        slots.clear()
        slots.update((row.slot, row) for row in event)
        paths.update(row.path for row in event)
        return paths
    previous = slots.pop(event.slot, None)
    paths = {previous.path} if previous else set()
    if not isinstance(event, CacheRemoval):
        slots[event.slot] = event
        paths.add(event.path)
    return paths


class Tn4Cache:
    """One gateway session. Feed ordered events from both directory watchers.

    The state is a projection, not a capture. Removed and suspect rows no longer
    contribute to it. The raw directories remain available for diagnostics.
    """

    def __init__(self) -> None:
        self._blocks: dict[int, CachedBlock] = {}
        self._status: dict[int, CachedStatus] = {}
        self._seconds = 0
        self.state = Tn4State()

    @property
    def blocks(self) -> Mapping[int, CachedBlock]:
        return self._blocks

    @property
    def operating(self) -> Mapping[int, CachedStatus]:
        return self._status

    def apply_blocks(
        self,
        event: BlockCacheSnapshot | CachedBlock | CacheRemoval,
    ) -> set[Tn4Path]:
        """Replace a snapshot or one slot. Return paths to redisplay."""
        rows = event.rows if isinstance(event, BlockCacheSnapshot) else event
        return self._rebuild(_replace(self._blocks, rows))

    def apply_status(
        self,
        event: StatusSnapshot | CachedStatus | CacheRemoval,
    ) -> set[Tn4Path]:
        """Use gateway observation time, not directory slot order."""
        if isinstance(event, StatusSnapshot):
            self._seconds = event.uptime_seconds
        elif isinstance(event, CachedStatus):
            elapsed = (event.observed_seconds - self._seconds) & _U32
            if elapsed <= _U32 // 2 or not self._status:
                self._seconds = event.observed_seconds
        rows = event.rows if isinstance(event, StatusSnapshot) else event
        return self._rebuild(_replace(self._status, rows))

    def forget(self, path: Tn4Path) -> set[Tn4Path]:
        """Discard both directories' evidence for a retired route."""
        for slot, block in tuple(self._blocks.items()):
            if block.path == path:
                del self._blocks[slot]
        for slot, sample in tuple(self._status.items()):
            if sample.path == path:
                del self._status[slot]
        return self._rebuild({path})

    def _rebuild(self, paths: set[Tn4Path]) -> set[Tn4Path]:
        # A master can inhibit members on other ports. Recompute those targets
        # even when the master itself disappeared from the new snapshot.
        if any(
            (air := self.state.air_status(p)) is not None and air.cycle is not None
            for p in paths
        ) or any(
            r.path in paths and r.message.message_id == AIR_MASTER
            for r in self._status.values()
        ):
            paths.update(
                r.path
                for r in self._status.values()
                if r.message.message_id in (AIR_MASTER, AIR_MEMBER)
            )
        for path in paths:
            self.state.forget(path)
        # A bank's first availability report invalidates its dependent rows.
        # Mix and tank pump runtimes sort before their banks by block ID alone.
        blocks = (b for b in self._blocks.values() if b.path in paths)
        for block in sorted(
            blocks,
            key=lambda b: (
                b.slots.header.block_id in INSTANCE_AVAILABILITY,
                b.slots.header.key,
            ),
        ):
            self.state.restore(
                Tn4Frame(block.path.port, 0, block.message.to_bytes(), from_cache=True),
            )
        valid = (
            r
            for r in self._status.values()
            if r.path in paths and not r.capture_gap and not r.predates_return
        )
        for sample in sorted(valid, key=self._order):
            self.state.restore(
                Tn4Frame(
                    sample.path.port,
                    (sample.observed_seconds * 1000) & _U32,
                    sample.message.to_bytes(),
                    from_cache=True,
                ),
                io=sample.io_report,
            )
        return paths

    def _order(self, row: CachedStatus) -> tuple[bool, int, int]:
        # Apply current master gates before interpreting member samples.
        return (
            row.message.message_id == AIR_MEMBER,
            -((self._seconds - row.observed_seconds) & _U32),
            row.slot,
        )
