"""TPCK binary framing for tekmar packets."""

from __future__ import annotations

from enum import Enum, auto
from typing import TYPE_CHECKING

from tekmar_tn4.exceptions import ProtocolError

from .packet import TYPE_TN4, Packet

if TYPE_CHECKING:
    from collections.abc import Iterable

SOF = 0xCA
EOF = 0x35
ESC = 0x2F
_STUFFED_BYTES = frozenset({SOF, EOF, ESC})
_MAX_DATA_LENGTH = 0xFF


class _State(Enum):
    WAIT_SOF = auto()
    LENGTH = auto()
    TYPE = auto()
    DATA = auto()
    CHECKSUM = auto()
    EOF = auto()


def checksum(packet_type: int, data: bytes) -> int:
    """Return the 8-bit TPCK checksum for a packet type and payload."""
    return (packet_type + len(data) + sum(data)) & 0xFF


def serialize(packet: Packet, *, literal_header: bool = False) -> bytes:
    """Serialize a packet into a TPCK frame."""
    if len(packet.data) > _MAX_DATA_LENGTH:
        msg = "TPCK payloads are limited to 255 bytes"
        raise ProtocolError(msg)

    frame = bytearray((SOF,))

    def append_stuffed(value: int) -> None:
        if value in _STUFFED_BYTES:
            frame.append(ESC)
        frame.append(value)

    if literal_header:
        frame.extend((len(packet.data), packet.type))
    else:
        append_stuffed(len(packet.data))
        append_stuffed(packet.type)
    for value in packet.data:
        append_stuffed(value)
    append_stuffed(checksum(packet.type, packet.data))
    frame.append(EOF)
    return bytes(frame)


class TpckParser:
    """Incremental TPCK stream parser."""

    def __init__(
        self,
        *,
        strict_checksum: bool = False,
        strict_framing: bool = False,
        literal_header: bool = False,
    ) -> None:
        self.strict_checksum = strict_checksum
        self.strict_framing = strict_framing
        self.literal_header = literal_header
        self._state = _State.WAIT_SOF
        self._escaped = False
        self._length_prefix: int | None = None
        self._length = 0
        self._type = 0
        self._data = bytearray()
        self._checksum = 0

    @property
    def in_frame(self) -> bool:
        """Whether a partial frame is awaiting more input."""
        return self._state is not _State.WAIT_SOF

    @property
    def at_frame_start(self) -> bool:
        """True just after accepting a start byte, including resynchronization."""
        return (
            self._state is _State.LENGTH
            and self._length_prefix is None
            and not self._escaped
        )

    def reset(self) -> None:
        """Reset parser state and wait for the next start-of-frame."""
        self._state = _State.WAIT_SOF
        self._escaped = False
        self._length_prefix = None
        self._length = 0
        self._type = 0
        self._data.clear()
        self._checksum = 0

    def feed_many(self, data: bytes | bytearray | Iterable[int]) -> list[Packet]:
        """Feed bytes into the parser and return all completed packets."""
        packets: list[Packet] = []
        for value in data:
            packet = self.feed(value)
            if packet is not None:
                packets.append(packet)
        return packets

    def finish(self) -> None:
        """Reject a capture ending in the middle of a TPCK frame."""
        if self._state is not _State.WAIT_SOF:
            msg = "incomplete TPCK frame"
            raise ProtocolError(msg)

    def _malformed(self) -> None:
        self.reset()
        if self.strict_framing:
            msg = "invalid TPCK framing or length"
            raise ProtocolError(msg)

    def feed(self, value: int) -> Packet | None:
        """Feed one byte into the parser."""
        value &= 0xFF

        if self._state is _State.WAIT_SOF:
            if value == SOF:
                self._start_frame()
            elif self.strict_framing:
                self._malformed()
            return None

        # Stock 485 native packets have literal length/type. Only lengths
        # 47 and 53 collide, and their next byte must be the native type.
        if self._length_prefix is not None:
            prefix, self._length_prefix = self._length_prefix, None
            if value == TYPE_TN4:
                self._length = prefix
                self._state = _State.TYPE
            elif prefix == ESC and value in _STUFFED_BYTES:
                self._escaped = True
            else:
                self._malformed()
                if value == SOF:
                    self._start_frame()
                return None
        elif (
            not self.literal_header
            and self._state is _State.LENGTH
            and value in (EOF, ESC)
        ):
            self._length_prefix = value
            return None
        literal = self.literal_header and self._state in (_State.LENGTH, _State.TYPE)
        if not literal:
            if self._escaped:
                self._escaped = False
                if self.strict_framing and value not in _STUFFED_BYTES:
                    self._malformed()
            elif value == ESC:
                self._escaped = True
                return None
            elif value == SOF:
                self._malformed()
                self._start_frame()
                return None
            elif value == EOF:
                if self._state is not _State.EOF:
                    self._malformed()
                    return None
                try:
                    return self._finish_frame()
                finally:
                    self.reset()

        self._append(value)
        return None

    def _append(self, value: int) -> None:
        if self._state is _State.LENGTH:
            self._length = value
            self._state = _State.TYPE
        elif self._state is _State.TYPE:
            self._type = value
            self._data.clear()
            self._state = _State.DATA if self._length else _State.CHECKSUM
        elif self._state is _State.DATA:
            self._data.append(value)
            if len(self._data) >= self._length:
                self._state = _State.CHECKSUM
        elif self._state is _State.CHECKSUM:
            self._checksum = value
            self._state = _State.EOF
        else:
            # The checksum must be followed by the unescaped frame terminator.
            self._malformed()

    def _start_frame(self) -> None:
        self._state = _State.LENGTH
        self._escaped = False
        self._length = 0
        self._type = 0
        self._data.clear()
        self._checksum = 0

    def _finish_frame(self) -> Packet | None:
        data = bytes(self._data)
        expected = checksum(self._type, data)
        if expected != self._checksum:
            if self.strict_checksum:
                msg = (
                    f"invalid TPCK checksum: expected 0x{expected:02X}, "
                    f"got 0x{self._checksum:02X}"
                )
                raise ProtocolError(msg)
            return None
        return Packet(self._type, data)
