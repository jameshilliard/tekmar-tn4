"""Local alert contacts on the 485, separate from tN4 bus traffic."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING, Self

from .protocol.trpc import TrpcService

if TYPE_CHECKING:
    from .protocol.trpc import TrpcPacket

ALERT_INPUT_METHOD = 0x1000
_UNKNOWN = 0xFF
ALERT_READING_BYTES = 2


class AlertInput(IntEnum):
    """485 silk-screen input numbers use one-based, wire channels use zero-based."""

    INPUT_1 = 0
    INPUT_2 = 1
    INPUT_3 = 2


@dataclass(frozen=True, slots=True)
class AlertInputReading:
    """Effective demand after the hardware polarity selection; None means unknown."""

    channel: AlertInput
    active: bool | None

    @classmethod
    def from_message(cls, message: TrpcPacket) -> Self | None:
        if (
            message.method_id != ALERT_INPUT_METHOD
            or message.service not in (TrpcService.REPORT, TrpcService.RESPONSE_REQUEST)
            or len(message.extra) != ALERT_READING_BYTES
        ):
            return None
        channel, value = message.extra
        if channel not in AlertInput or value not in (0, 1, _UNKNOWN):
            return None
        return cls(AlertInput(channel), None if value == _UNKNOWN else bool(value))
