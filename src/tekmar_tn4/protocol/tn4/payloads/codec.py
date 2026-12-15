"""Common primitives for native payload decoders."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .catalog import Optimum, Priority, named
from .layouts import H_UNAVAILABLE

if TYPE_CHECKING:
    from collections.abc import Mapping

Fields = dict[str, str | int | float]
SETBACK = (
    "wake",
    "unoccupied_4",
    "occupied_4",
    "sleep",
    "occupied_2",
    "unoccupied_2",
    "away",
    "unknown",
)


def require_type(value: object, kind: type[object]) -> None:
    if not isinstance(value, kind):
        msg = f"expected a {kind.__name__}"
        raise TypeError(msg)


def integer_field(fields: Mapping[str, object], name: str) -> int | None:
    value = fields.get(name)
    return value if isinstance(value, int) else None


class ShortPayloadError(ValueError):
    def __init__(self, offset: int, required: int, available: int) -> None:
        super().__init__(f"need_{required}_bytes_have_{available}")
        self.offset = offset
        self.required = required
        self.available = available


class Reader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, n: int) -> bytes:
        end = self.pos + n
        if end > len(self.data):
            raise ShortPayloadError(self.pos, end, len(self.data))
        field = self.data[self.pos : end]
        self.pos = end
        return field

    def byte(self) -> int:
        return self.take(1)[0]

    def word(self) -> int:
        return int.from_bytes(self.take(2), "little")

    def dword(self) -> int:
        return int.from_bytes(self.take(4), "little")

    @property
    def remaining(self) -> bytes:
        return self.data[self.pos :]


def fahrenheit(raw: int | None, *, deg_e: bool = False) -> float | None:
    if raw is None or raw == 0 or raw in ((0xFF,) if deg_e else H_UNAVAILABLE):
        return None
    return round(raw * 0.9 + 32, 1) if deg_e else (raw - 850) / 10


def temp(name: str, raw: int, *, deg_e: bool = False) -> Fields:
    fields: Fields = {name + "_raw": raw}
    if (value := fahrenheit(raw, deg_e=deg_e)) is not None:
        fields[name + "_f"] = value
    elif raw != 0:
        fields[name] = "unavailable"
    return fields


def status_flags(value: int) -> Fields:
    setback = (value >> 1) & 7
    fields: Fields = {
        "enabled": value & 1,
        "setback_state": setback,
        "setback_name": SETBACK[setback],
    }
    fields.update(named("optimum_start", (value >> 4) & 3, Optimum))
    fields.update(named("priority", value >> 6, Priority))
    return fields
