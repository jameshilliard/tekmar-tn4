"""Session-local discovery of cooperating clients on one shared UART."""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, replace
from functools import cache
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

from ._bridge_diagnostics import ERROR_REPORTING_METHOD
from .exceptions import ConnectionClosedError, SubscriptionConflictError, TekmarError
from .protocol.bridge import (
    ADD_SUBSCRIPTION,
    ALL_STREAMS,
    CLIENT_PRESENCE_METHOD,
    MAX_VERSION,
    MODE_METHOD,
    NORMAL_BLOCK_CACHE_METHOD,
    NORMAL_PRESENCE_METHOD,
    NORMAL_STATUS_CACHE_METHOD,
    NORMAL_TRACE_METHOD,
    Announcement,
    AnnouncementKind,
    ClientRole,
    Subscriptions,
)
from .protocol.trpc import TrpcCommand, TrpcMethod, TrpcPacket, TrpcService

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

_HEARTBEAT = 30
_MAX_AGE = 3 * _HEARTBEAT
_MAX_CLIENTS = 256
_ECHO_TIMEOUT = 5
_REPLY_WINDOW = 0.5
_LOGGER = logging.getLogger(__name__)
_REPORTS = Subscriptions(reporting=True)
_SETBACKS = Subscriptions(setbacks=True)
_DIRECTORIES = {
    NORMAL_BLOCK_CACHE_METHOD: Subscriptions(block_cache=True),
    NORMAL_STATUS_CACHE_METHOD: Subscriptions(status_cache=True),
    NORMAL_PRESENCE_METHOD: Subscriptions(presence=True),
}
_STREAM_METHODS = {
    *_DIRECTORIES,
    TrpcMethod.REPORTING_STATE,
    TrpcMethod.SETBACK_ENABLE,
    MODE_METHOD,
    NORMAL_TRACE_METHOD,
    ERROR_REPORTING_METHOD,
}


def _removals(message: TrpcPacket) -> Subscriptions | None:
    """Identify streams an Update can remove regardless of current MCU state."""
    if message.service is not TrpcService.UPDATE:
        return None
    if message.method is TrpcMethod.REPORTING_STATE:
        return _REPORTS if message.get("state") == 0 else None
    if message.method is TrpcMethod.SETBACK_ENABLE:
        return _SETBACKS if message.get("enable") == 0 else None
    method, payload = message.method_id, message.extra
    if method == MODE_METHOD and payload.startswith(b"\x01"):
        return ALL_STREAMS
    if len(payload) != 1 or payload[0] & ADD_SUBSCRIPTION:
        return None
    mask = payload[0]
    if method == NORMAL_TRACE_METHOD and ALL_STREAMS.trace_mask & ~mask:
        return Subscriptions(trace_mask=ALL_STREAMS.trace_mask & ~mask)
    if method == ERROR_REPORTING_METHOD and ALL_STREAMS.error_mask & ~mask:
        return Subscriptions(error_mask=ALL_STREAMS.error_mask & ~mask)
    return _DIRECTORIES.get(method) if not mask else None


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
    wants: Subscriptions


class ClientPresence:
    """Live roster for one Normal connection. Only echoed reports count."""

    def __init__(self, role: ClientRole) -> None:
        self._role = role
        self._id = new_session_id()
        self._version = ""
        self._peers: dict[int, tuple[float, LinkClient]] = {}
        self._incomplete_until = 0.0
        self._reply = asyncio.Event()
        self._changed = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._send: Callable[[TrpcPacket], Awaitable[None]] | None = None
        self._lock = asyncio.Lock()
        self._pending: tuple[bytes, asyncio.Event] | None = None
        self._report_owner = ContextVar[object | None]("report_owner", default=None)
        self._requests: dict[object, Subscriptions] = {}

    @property
    def wants(self) -> Subscriptions:
        """The union requested by this connection, not necessarily enabled yet."""
        result = Subscriptions()
        for request in self._requests.values():
            result |= request
        return result

    @property
    def requested(self) -> Subscriptions:
        """Combine local needs with the latest requests heard from live peers."""
        result = self.wants
        for peer in self.snapshot():
            if not peer.local:
                result |= peer.wants
        return result

    def check(self, removals: Subscriptions) -> None:
        if self._task is None:
            msg = "connection ended during subscription check"
            raise ConnectionClosedError(msg)
        if time.monotonic() < self._incomplete_until:
            msg = "client roster is incomplete; leaving streams unchanged"
            raise SubscriptionConflictError(msg)
        if self.requested.overlaps(removals):
            msg = "stream still requested by a Normal client; leaving it enabled"
            raise SubscriptionConflictError(msg)

    async def prepare(self, message: TrpcCommand | TrpcPacket) -> None:
        """Collect peer requests before taking the UART transaction lock."""
        if (
            message.service != TrpcService.UPDATE
            or message.method_id not in _STREAM_METHODS
        ):
            return
        if isinstance(message, TrpcCommand):
            message = message.to_message()
        if message.method is TrpcMethod.REPORTING_STATE:
            await self.set_reports(reporting=bool(message.get("state")))
        elif message.method is TrpcMethod.SETBACK_ENABLE:
            await self.set_reports(setbacks=bool(message.get("enable")))
        if removals := _removals(message):
            await self.query()
            self.check(removals)

    def check_write(self, message: TrpcPacket) -> None:
        """Recheck announcements that arrived while waiting for the writer."""
        if removals := _removals(message):
            self.check(removals)

    async def _confirm(self, kind: AnnouncementKind) -> None:
        if self._send is None:
            msg = "client presence is not running"
            raise ConnectionClosedError(msg)
        packet = self._message(kind)
        event = asyncio.Event()
        self._pending = packet.extra, event
        try:
            await self._send(packet)
            async with asyncio.timeout(_ECHO_TIMEOUT):
                await event.wait()
            if self._task is None:
                msg = "connection closed before client announcement was confirmed"
                raise ConnectionClosedError(msg)
        finally:
            self._pending = None

    async def query(self) -> tuple[LinkClient, ...]:
        """Prompt peers to respond; later or missed replies remain possible."""
        async with self._lock:
            await self._confirm(AnnouncementKind.JOIN)
        await asyncio.sleep(_REPLY_WINDOW)
        return self.snapshot()

    async def set_reports(
        self,
        *,
        reporting: bool | None = None,
        setbacks: bool | None = None,
    ) -> None:
        """Retain this connection's stock report requirements until changed."""
        async with self._lock:
            before = self.wants
            owner = self._report_owner.get()
            old = self._requests.get(owner, Subscriptions())
            self._requests[owner] = replace(
                old,
                reporting=old.reporting if reporting is None else reporting,
                setbacks=old.setbacks if setbacks is None else setbacks,
            )
            if before != self.wants:
                try:
                    await self._confirm(AnnouncementKind.PRESENT)
                except BaseException:
                    self._requests[owner] = old
                    raise

    @asynccontextmanager
    async def report_scope(self) -> AsyncIterator[None]:
        """Bind stock reporting commands to one downstream connection."""
        owner = object()
        marker = self._report_owner.set(owner)
        try:
            yield
        finally:
            self._report_owner.reset(marker)
            await self._release(owner)

    @asynccontextmanager
    async def require(self, wanted: Subscriptions) -> AsyncIterator[None]:
        """Advertise the streams needed in a scope without switching them on or off."""
        token = object()
        async with self._lock:
            before = self.wants
            self._requests[token] = wanted
            if self.wants != before:
                try:
                    await self._confirm(AnnouncementKind.PRESENT)
                except BaseException:
                    del self._requests[token]
                    raise
        try:
            yield
        finally:
            await self._release(token)

    async def _release(self, token: object) -> None:
        async with self._lock:
            before = self.wants
            self._requests.pop(token, None)
            if self._send is not None and self.wants != before:
                # Missed releases are repaired by the next heartbeat or expiry.
                with suppress(TekmarError, OSError):
                    await self._confirm(AnnouncementKind.PRESENT)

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
            # A peer can expire between our own heartbeats.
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
        if local and self._pending is not None and payload == self._pending[0]:
            self._pending[1].set()
        if not local and data.kind is AnnouncementKind.JOIN:
            self._reply.set()
        self._peers.pop(key, None)
        if len(self._peers) >= _MAX_CLIENTS:
            del self._peers[next(iter(self._peers))]
            self._incomplete_until = time.monotonic() + _MAX_AGE
        peer = LinkClient(key, data.role, data.version, local, time.time(), data.wants)
        self._peers[key] = time.monotonic(), peer
        self._notify()

    def _message(self, kind: AnnouncementKind) -> TrpcPacket:
        wants = Subscriptions() if kind == AnnouncementKind.LEAVE else self.wants
        record = Announcement(kind, self._role, self._id, self._version, wants)
        return TrpcPacket(
            TrpcService.UPDATE,
            CLIENT_PRESENCE_METHOD,
            extra=record.encode(),
        )

    async def start(self, send: Callable[[TrpcPacket], Awaitable[None]]) -> None:
        self._version = await asyncio.to_thread(_version)
        self._send = send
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
                async with self._lock:
                    await send(self._message(AnnouncementKind.PRESENT))
            except (TekmarError, OSError) as err:
                # Recompute current needs at the next heartbeat or peer query.
                # Session shutdown and update handoff cancel this task.
                _LOGGER.debug("Client announcement failed: %s", err)

    async def stop(self) -> TrpcPacket | None:
        """Forget the connection and return a best-effort departure for clean closes."""
        task, self._task = self._task, None
        self._send = None
        if self._pending is not None:
            self._pending[1].set()
        if task is None:
            return None
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        self._peers.clear()
        self._notify()
        return self._message(AnnouncementKind.LEAVE)


@asynccontextmanager
async def protect(
    clients: ClientPresence | None,
    wanted: Subscriptions,
) -> AsyncIterator[None]:
    """Only a negotiated Normal connection can advertise stream requirements."""
    if clients is None:
        yield
    else:
        async with clients.require(wanted):
            yield
