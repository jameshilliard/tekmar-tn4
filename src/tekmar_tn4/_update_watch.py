"""Passive UART ownership after another client takes the gateway into ISP."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .exceptions import ConnectionClosedError
from .protocol.bridge import (
    ENTER_UPDATE_METHOD,
    UPDATE_SESSION_METHOD,
    UpdatePhase,
    UpdateSession,
)
from .protocol.packet import TYPE_TRPC
from .protocol.tpck import TpckParser
from .protocol.trpc import TrpcService

if TYPE_CHECKING:
    from .protocol.packet import Packet

_QUIET_SECONDS = 5 * 60
_REPLY = bytes([TrpcService.RESPONSE_UPDATE])
_SESSION = _REPLY + UPDATE_SESSION_METHOD.to_bytes(4, "little")
_HANDOFF = _REPLY + ENTER_UPDATE_METHOD.to_bytes(4, "little")


def update_notice(packet: Packet) -> UpdateSession | None:
    if packet.type != TYPE_TRPC or not packet.data.startswith(_SESSION):
        return None
    return UpdateSession.decode(packet.data[len(_SESSION) :])


def manual_handoff(packet: Packet) -> bool:
    return packet.type == TYPE_TRPC and packet.data == _HANDOFF


@dataclass(slots=True)
class UpdateWatch:
    """Carried by a gateway endpoint, not a single TCP connection."""

    owner: int | None = None
    deadline: float | None = None
    following: bool = False

    def begin(self, owner: int | None) -> None:
        self.owner = owner
        self.following = True
        self.deadline = asyncio.get_running_loop().time() + _QUIET_SECONDS

    async def wait(self, reader: asyncio.StreamReader, pending: bytes = b"") -> None:
        """Listen only. Timeout or completion permits identification, never a write."""
        parser = TpckParser(strict_checksum=False)
        loop = asyncio.get_running_loop()
        before_frame = self.deadline
        while self.deadline is not None:
            if pending:
                data, pending = pending, b""
            else:
                deadline = self.deadline
                timer = asyncio.timeout_at(deadline)
                try:
                    async with timer:
                        data = await reader.read(4096)
                except TimeoutError:
                    if not timer.expired():
                        raise
                    if self.deadline == deadline:
                        self.deadline = None
                    continue
                if not data:
                    msg = "gateway disconnected during another client's update"
                    raise ConnectionClosedError(msg)
            # A truncated TPCK header can precede ROM echoes. Treat every
            # fragment as activity until a complete valid frame proves otherwise.
            renew = loop.time() + _QUIET_SECONDS
            for byte in data:
                if (packet := parser.feed(byte)) is None:
                    if parser.at_frame_start:
                        before_frame = self.deadline
                    self.deadline = renew
                    continue
                self.deadline = before_frame
                if manual_handoff(packet):
                    self.begin(None)
                    continue
                if (notice := update_notice(packet)) is None:
                    continue
                if notice.phase is UpdatePhase.ACQUIRE:
                    self.begin(notice.owner)
                elif notice.phase is UpdatePhase.COMPLETE and self.owner in (
                    None,
                    notice.owner,
                ):
                    self.deadline = None
            if self.deadline is not None and self.deadline <= loop.time():
                self.deadline = None
