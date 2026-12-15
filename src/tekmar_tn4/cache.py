"""Project the two Normal-mode directories into one read-only device view."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._slot_directory import CacheRemoval
from .block_cache import BlockCacheSnapshot, CachedBlock
from .devices.identity import DeviceIdentity
from .devices.state import Tn4Path, Tn4State
from .protocol.tn4.message import Tn4Frame
from .protocol.tn4.payloads.climate import AIR_MASTER, AIR_MEMBER
from .protocol.tn4.payloads.products import INSTANCE_AVAILABILITY
from .status_cache import CachedStatus, StatusSnapshot

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

_U32 = 0xFFFF_FFFF


def _discard[R: (CachedBlock, CachedStatus)](
    slots: dict[int, R],
    paths: set[Tn4Path],
) -> None:
    for slot in [key for key, row in slots.items() if row.path in paths]:
        del slots[slot]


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
        *,
        live_identity: Callable[[Tn4Path], DeviceIdentity | None] | None = None,
    ) -> set[Tn4Path]:
        """Retire incompatible evidence before projecting the new assignment."""
        if isinstance(event, BlockCacheSnapshot):
            old = self._blocks.values()
            retired = self._retired(old, event.rows, live_identity)
            paths = _replace(self._blocks, event.rows)
        else:
            previous = self._blocks.get(event.slot)
            retired = self._retired(
                (previous,) if previous else (),
                (event,) if isinstance(event, CachedBlock) else (),
                live_identity,
            )
            # A delta vouches for just its own row. A snapshot, in contrast,
            # supplies all the blocks belonging to the new assignment.
            if retired:
                _discard(self._blocks, retired)
            paths = _replace(self._blocks, event)
        if retired:
            _discard(self._status, retired)
        return self._rebuild(paths | retired)

    def _retired(
        self,
        removed: Iterable[CachedBlock],
        incoming: Iterable[CachedBlock],
        live_identity: Callable[[Tn4Path], DeviceIdentity | None] | None,
    ) -> set[Tn4Path]:
        # Status has its own directory and may arrive before the first identity.
        # A missing or conflicting *previously known* identity ends that binding.
        retired = {
            row.path
            for row in removed
            if row.slots.header.block_id == 0 and self.state.identity(row.path)
        }
        for row in incoming:
            if row.slots.header.block_id != 0:
                continue
            path = row.path
            previous = self.state.identity(path)
            if previous is None and live_identity is not None:
                previous = live_identity(path)
            if previous is None:
                continue
            identity = DeviceIdentity.from_report(row.message.identity_block)
            if identity is None or identity.merge(previous) is None:
                retired.add(path)
            else:
                retired.discard(path)
        return retired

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
        _discard(self._blocks, {path})
        _discard(self._status, {path})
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
