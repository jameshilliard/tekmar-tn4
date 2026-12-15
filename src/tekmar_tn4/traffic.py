"""Read gateway-owned traffic counters without enabling tracing."""

from __future__ import annotations

from dataclasses import dataclass
from struct import Struct
from typing import TYPE_CHECKING

from ._bridge_diagnostics import MAX_COUNTER
from .constants import TN4_PORTS
from .devices.state import Tn4Path
from .exceptions import ProtocolError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

_DIRECTORY = Struct("<HHI")
_INDEX = Struct("<H")
_PORT = Struct("<B7I")
_PATH = Struct("<4B4I")
_ENTRY = Struct("<H3B4I")
_MAX_NATIVE_NODE = 31
_REPLY_SIZES = {
    0: (_DIRECTORY.size,),
    1: (_PORT.size,),
    _INDEX.size: (_INDEX.size, _ENTRY.size),  # End cursor or occupied row.
    3: (_PATH.size,),
}


def traffic_reply_sizes(key: bytes) -> tuple[int, ...]:
    """Distinguish port, path, and cursor replies with overlapping prefixes."""
    return _REPLY_SIZES[len(key)]


@dataclass(frozen=True, slots=True)
class FrameCounts:
    rx_valid: int
    tx_ack: int
    tx_no_ack: int
    tx_failed: int

    @property
    def tx_attempts(self) -> int:
        """All recorded attempts, not just acknowledged completions."""
        return min(MAX_COUNTER, self.tx_ack + self.tx_no_ack + self.tx_failed)


@dataclass(frozen=True, slots=True)
class PortTraffic:
    port: int
    counts: FrameCounts
    rx_invalid: int
    rx_untracked: int
    tx_unattributed: int


@dataclass(frozen=True, slots=True)
class DeviceTraffic:
    path: Tn4Path
    counts: FrameCounts


def _unpack(layout: Struct, body: bytes) -> tuple[int, ...]:
    if len(body) != layout.size:
        msg = (
            f"invalid traffic response length: expected {layout.size}, got {len(body)}"
        )
        raise ProtocolError(msg)
    return layout.unpack(body)


class TrafficCounters:
    """Read boot-lifetime port counters and retained per-device route totals."""

    def __init__(self, request: Callable[[bytes], Awaitable[bytes]]) -> None:
        self._request = request

    async def port(self, port: int) -> PortTraffic:
        if port not in TN4_PORTS:
            msg = f"invalid tN4 port: {port}"
            raise ValueError(msg)
        p, rx, ack, no_ack, failed, invalid, untracked, unattributed = _unpack(
            _PORT,
            await self._request(bytes([port])),
        )
        if p != port:
            msg = "traffic response port mismatch"
            raise ProtocolError(msg)
        return PortTraffic(
            p,
            FrameCounts(rx, ack, no_ack, failed),
            invalid,
            untracked,
            unattributed,
        )

    async def device(self, path: Tn4Path) -> DeviceTraffic | None:
        key = bytes((path.port, path.subnet, path.node))
        p, s, n, present, *values = _unpack(_PATH, await self._request(key))
        if (
            (p, s, n) != tuple(key)
            or present not in (0, 1)
            or (not present and any(values))
        ):
            msg = "invalid device traffic response"
            raise ProtocolError(msg)
        return DeviceTraffic(path, FrameCounts(*values)) if present else None

    async def devices(self) -> AsyncIterator[DeviceTraffic]:
        """Yield one generation of paths; never combine recycled row indices."""
        for _ in range(3):
            before = _unpack(_DIRECTORY, await self._request(b""))
            capacity, used, _generation = before
            if not capacity or used > capacity:
                msg = "invalid traffic directory size"
                raise ProtocolError(msg)
            rows = {}
            for index in range(used):
                key = _INDEX.pack(index)
                body = await self._request(key)
                if body == key:
                    break
                i, p, s, n, *values = _unpack(_ENTRY, body)
                if i != index or p not in TN4_PORTS or n > _MAX_NATIVE_NODE:
                    msg = "invalid traffic directory entry"
                    raise ProtocolError(msg)
                path = Tn4Path(p, s, n)
                rows[path] = DeviceTraffic(path, FrameCounts(*values))
            if before != _unpack(_DIRECTORY, await self._request(b"")):
                continue
            if len(rows) != used:
                msg = "inconsistent traffic directory"
                raise ProtocolError(msg)
            for row in rows.values():
                yield row
            return
        msg = "traffic directory changed during every read"
        raise ProtocolError(msg)
