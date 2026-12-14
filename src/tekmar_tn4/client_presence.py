"""Session-local discovery of cooperating clients on one shared UART."""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
from contextlib import suppress
from dataclasses import dataclass
from functools import cache
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

from .exceptions import TekmarError
from .protocol.bridge import (
    CLIENT_PRESENCE_METHOD,
    MAX_VERSION,
    Announcement,
    AnnouncementKind,
    ClientRole,
)
from .protocol.trpc import TrpcPacket, TrpcService

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

_HEARTBEAT = 30
_MAX_AGE = 3 * _HEARTBEAT
_MAX_CLIENTS = 256
_LOGGER = logging.getLogger(__name__)


def new_session_id() -> int:
    return secrets.randbelow((1 << 64) - 1) + 1


@cache
def _version() -> str:
    try:
        label = version("tekmar-tn4")
    except PackageNotFoundError:
        return "source"
    # Never broadcast a local build suffix that may contain host details.
    return label.partition("+")[0][:MAX_VERSION]


@dataclass(frozen=True, slots=True)
class LinkClient:
    """One self-reported connection, not an authenticated device or user."""

    session_id: int
    role: int
    version: str
    local: bool
    last_seen: float


class ClientPresence:
    """Live roster for one Normal connection. Only echoed reports count."""

    def __init__(self, role: ClientRole) -> None:
        self._role = role
        self._id = new_session_id()
        self._version = ""
        self._peers: dict[int, tuple[float, LinkClient]] = {}
        self._reply = asyncio.Event()
        self._changed = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def snapshot(self) -> tuple[LinkClient, ...]:
        """Clients heard within the last three heartbeat intervals, including self."""
        self._expire()
        return tuple(peer for _, peer in self._peers.values())

    async def updates(self) -> AsyncIterator[tuple[LinkClient, ...]]:
        """Yield the current roster and subsequent snapshots, coalescing bursts."""
        while self._task is not None:
            current = self.snapshot()
            changed = self._changed
            yield current
            # A peer's lease can expire between our own heartbeats.
            oldest = next(iter(self._peers.values()), None)
            delay = None if oldest is None else oldest[0] + _MAX_AGE - time.monotonic()
            with suppress(TimeoutError):
                async with asyncio.timeout(delay):
                    await changed.wait()
        yield ()

    def _notify(self) -> None:
        self._changed.set()
        self._changed = asyncio.Event()

    def _expire(self) -> None:
        cutoff = time.monotonic() - _MAX_AGE
        expired = [key for key, (heard, _) in self._peers.items() if heard <= cutoff]
        for key in expired:
            del self._peers[key]
        if expired:
            self._notify()

    def record(self, payload: bytes) -> None:
        if self._task is None or (data := Announcement.decode(payload)) is None:
            return
        key = data.session_id
        if data.kind is AnnouncementKind.LEAVE:
            if self._peers.pop(key, None):
                self._notify()
            return
        local = key == self._id
        if not local and data.kind is AnnouncementKind.JOIN:
            self._reply.set()
        self._peers.pop(key, None)
        if len(self._peers) >= _MAX_CLIENTS:
            del self._peers[next(iter(self._peers))]
        peer = LinkClient(key, data.role, data.version, local, time.time())
        self._peers[key] = time.monotonic(), peer
        self._notify()

    def _message(self, kind: AnnouncementKind) -> TrpcPacket:
        record = Announcement(kind, self._role, self._id, self._version)
        return TrpcPacket(
            TrpcService.UPDATE,
            CLIENT_PRESENCE_METHOD,
            extra=record.encode(),
        )

    async def start(self, send: Callable[[TrpcPacket], Awaitable[None]]) -> None:
        self._version = await asyncio.to_thread(_version)
        self._task = asyncio.create_task(
            self._announce(send),
            name="tN4 client presence",
        )
        try:
            await send(self._message(AnnouncementKind.JOIN))
        except BaseException:
            await self.stop()
            raise

    async def _announce(self, send: Callable[[TrpcPacket], Awaitable[None]]) -> None:
        while True:
            try:
                async with asyncio.timeout(_HEARTBEAT):
                    await self._reply.wait()
                # Stagger replies from different hosts and coalesce simultaneous joins.
                await asyncio.sleep((50 + secrets.randbelow(200)) / 1000)
            except TimeoutError:
                pass
            self._expire()
            self._reply.clear()
            try:
                await send(self._message(AnnouncementKind.PRESENT))
            except (TekmarError, OSError) as err:
                _LOGGER.debug("Client presence stopped: %s", err)
                return

    async def stop(self) -> TrpcPacket | None:
        """Forget the connection and return a best-effort departure for clean closes."""
        task, self._task = self._task, None
        if task is None:
            return None
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        self._peers.clear()
        self._notify()
        return self._message(AnnouncementKind.LEAVE)
