"""Thermostat output reports and stored adjustment tables."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING

from .catalog import Optimum, OutputStatus, SlabState, named
from .codec import Fields, Reader, fahrenheit, integer_field, require_type, temp
from .layouts import SETPOINT_FIELDS

if TYPE_CHECKING:
    from collections.abc import Mapping

FAN_STATUS = 0x25F
SLAB_STATUS = 0x26F
HUMIDITY_STATUS = 0x323
FAN_SETUP = 0x08
HUMIDITY_SETUP = 0xA3
_PERCENT_MAX = 100
_DEGE_UNAVAILABLE = 0xFF
_TARGET_TEMP_STEP = 0.5
_HUMIDITY_LIMITED_MODELS = frozenset({"553", "557"})
_HUMIDITY_RANGE = range(20, 81)


def _percent(raw: int | None) -> int | None:
    return raw if raw is not None and 0 <= raw <= _PERCENT_MAX else None


@dataclass(frozen=True, slots=True)
class FanDuctStatus:
    flags: int
    duct_raw: int
    coil_raw: int

    @classmethod
    def read(cls, r: Reader) -> FanDuctStatus:
        return cls(r.byte(), r.word(), r.word())

    @property
    def fan1(self) -> int:
        return self.flags & 3

    @property
    def fan2(self) -> int:
        return self.flags >> 2 & 3

    @property
    def duct_temperature_f(self) -> float | None:
        return fahrenheit(self.duct_raw)

    @property
    def coil_temperature_f(self) -> float | None:
        return fahrenheit(self.coil_raw)

    def fields(self) -> Fields:
        return (
            named("fan1", self.fan1, OutputStatus)
            | named("fan2", self.fan2, OutputStatus)
            | named("optimum_start", self.flags >> 4 & 3, Optimum)
            | {
                "freeze_protect": self.flags >> 6 & 1,
                "reserved": self.flags >> 7,
            }
            | (temp("duct_temp", self.duct_raw) | temp("coil_temp", self.coil_raw))
        )


@dataclass(frozen=True, slots=True)
class SlabStatus:
    flags: int
    target_raw: int
    current_raw: int

    @classmethod
    def read(cls, r: Reader) -> SlabStatus:
        return cls(r.byte(), r.byte(), r.word())

    @property
    def primary(self) -> bool:
        # J1196J at 0x6214 tests the entire byte, not just the low status bits.
        return self.flags < 2

    @property
    def temperature_f(self) -> float | None:
        return fahrenheit(self.current_raw)

    def fields(self) -> Fields:
        return (
            named("slab_status", self.flags & 7, SlabState)
            | {
                "reserved": self.flags >> 3,
                "primary_target": self.primary,
            }
            | (
                temp("target", self.target_raw, deg_e=True)
                | temp("current", self.current_raw)
            )
        )


def humidity_query(r: Reader) -> Fields:
    fields: Fields = {"target_subnet": r.byte(), "node_selector": r.dword()}
    if len(r.remaining) >= 4:
        fields["direct_node_selector"] = r.dword()
    return fields


@dataclass(frozen=True, slots=True)
class HumidityStatus:
    flags: int
    control_raw: int
    dewpoint_raw: int
    internal_raw: int
    sensor_bytes: bytes
    humidify_target_raw: int | None
    dehumidify_target_raw: int | None

    @classmethod
    def read(cls, r: Reader) -> HumidityStatus:
        count, flags, control = r.take(3)
        dewpoint, internal = r.word(), r.byte()
        # The 486 indexes the targets at 6+count and 7+count. Older indexed
        # readers overlap the last sensor and first target; keep the sensors raw.
        return cls(
            flags,
            control,
            dewpoint,
            internal,
            r.take(count),
            r.byte() if r.remaining else None,
            r.byte() if r.remaining else None,
        )

    @property
    def relative_percent(self) -> int | None:
        return _percent(self.control_raw)

    @property
    def humidify_target_percent(self) -> int | None:
        return _percent(self.humidify_target_raw)

    @property
    def dehumidify_target_percent(self) -> int | None:
        return _percent(self.dehumidify_target_raw)

    @property
    def dewpoint_f(self) -> float | None:
        return fahrenheit(self.dewpoint_raw)

    def fields(self) -> Fields:
        values: Fields = {
            "count": len(self.sensor_bytes),
            "flags": self.flags,
            "internal_sensor_raw": self.internal_raw,
            "sensor_bytes_hex": self.sensor_bytes.hex(),
        }
        values.update(temp("dewpoint", self.dewpoint_raw))
        for name, value in (
            ("control", self.control_raw),
            ("humidity_current_target", self.humidify_target_raw),
            ("dehumidity_current_target", self.dehumidify_target_raw),
        ):
            if value is not None:
                values[name] = value
                if (percent := _percent(value)) is not None:
                    values[name + "_percent"] = percent
        return values


class TargetSlot(IntEnum):
    """Physical byte offsets. Air setback codes and schedule phases are not offsets."""

    WAKE = 0
    UNOCCUPIED = 1
    OCCUPIED = 2
    SLEEP = 3
    AWAY = 4


class ThermostatTarget(IntEnum):
    HEAT = 0x05
    COOL = 0x06
    FLOOR = 0x07
    FAN = 0x09
    HUMIDIFY = 0xA4
    DEHUMIDIFY = 0xA5

    @property
    def temperature(self) -> bool:
        return self in (self.HEAT, self.COOL, self.FLOOR)

    def step(self, model: str) -> float:
        """Smallest representable change in Celsius or physical percent."""
        if self.temperature:
            return _TARGET_TEMP_STEP
        return fan_step(model) if self is self.FAN else 1

    def bounds(self, model: str) -> tuple[float, float]:
        """Outer bounds in physical units, before any device-reported limits."""
        if self.temperature:
            return _TARGET_TEMP_STEP, (_DEGE_UNAVAILABLE - 1) * _TARGET_TEMP_STEP
        limited_rh = self is not self.FAN and model in _HUMIDITY_LIMITED_MODELS
        return 0, _HUMIDITY_RANGE[-1] if limited_rh else _PERCENT_MAX

    def encode_value(self, value: float, model: str) -> int:
        """Encode a representable Celsius or physical percentage setting."""
        low, high = self.bounds(model)
        step = self.step(model)
        if isinstance(value, bool) or not low <= value <= high or value % step:
            if self.temperature:
                msg = "expected a representable positive half-degree Celsius target"
                raise ValueError(
                    msg,
                )
            msg = f"expected a percentage in increments of {step:g} for {model}"
            raise ValueError(
                msg,
            )
        if (
            self in (self.HUMIDIFY, self.DEHUMIDIFY)
            and model in _HUMIDITY_LIMITED_MODELS
            and value
            and value not in _HUMIDITY_RANGE
        ):
            msg = "expected Off (0) or a humidity target of 20 to 80 percent"
            raise ValueError(
                msg,
            )
        return int(value / step)

    def physical_value(self, raw: int | None, model: str) -> float | int | None:
        if raw is None:
            return None
        if self.temperature:
            return raw * _TARGET_TEMP_STEP if 0 < raw < _DEGE_UNAVAILABLE else None
        return _percent(raw * fan_step(model) if self is self.FAN else raw)


def fan_step(model: str | None) -> int:
    return 10 if model in ("544", "545", "546") else 1


@dataclass(frozen=True, slots=True)
class TargetTable:
    model: str
    target: ThermostatTarget
    slots: tuple[int | None, ...]
    maximum_raw: int | None

    @classmethod
    def from_report(
        cls,
        model: str,
        target: ThermostatTarget,
        fields: Mapping[str, object],
    ) -> TargetTable:
        suffix = (
            "_raw"
            if target.temperature
            else "_fan_percent"
            if target is ThermostatTarget.FAN
            else "_target_rh_percent"
        )
        return cls(
            model,
            target,
            tuple(integer_field(fields, name + suffix) for name in SETPOINT_FIELDS),
            integer_field(fields, "maximum_raw")
            if target is ThermostatTarget.FLOOR
            else None,
        )

    def raw(self, slot: TargetSlot) -> int | None:
        require_type(slot, TargetSlot)
        return self.slots[slot]

    def value(self, slot: TargetSlot) -> float | int | None:
        """Degrees Celsius or physical percent; zero fan is Auto, not a fan output."""
        return self.target.physical_value(self.raw(slot), self.model)


@dataclass(frozen=True, slots=True)
class FanSetup:
    stages_raw: int | None
    ventilation_raw: int | None
    minimum_heating_coil_temp_raw: int | None
    maximum_cooling_coil_temp_raw: int | None
    delay_raw: int | None
    purge_raw: int | None
    heating_purge_raw: int | None
    cooling_purge_raw: int | None

    @classmethod
    def from_report(cls, fields: Mapping[str, object]) -> FanSetup:
        return cls(
            integer_field(fields, "fan_stage_flags"),
            integer_field(fields, "fan_ventilation_flags"),
            integer_field(fields, "minimum_heating_coil_temp_raw"),
            integer_field(fields, "maximum_cooling_coil_temp_raw"),
            integer_field(fields, "fan_delay"),
            integer_field(fields, "fan_purge"),
            integer_field(fields, "heating_purge"),
            integer_field(fields, "cooling_purge"),
        )

    @property
    def enabled(self) -> bool | None:
        """SW 11's adjustment eligibility, not evidence that a fan is running."""
        stages, vent = self.stages_raw, self.ventilation_raw
        if stages is not None and any(
            (stages >> shift & 3) in (1, 2) for shift in (2, 4, 6)
        ):
            return True
        if vent is not None:
            if (vent & 3) in (1, 2) or (vent >> 2 & 3) in (1, 2):
                return True
            if (vent >> 2 & 3) == 3 and stages is not None and (stages & 3) != 2:
                return True
        return None if stages is None or vent is None else False


@dataclass(frozen=True, slots=True)
class HumiditySetup:
    humidify_raw: int | None
    dehumidify_raw: int | None

    @classmethod
    def from_report(cls, fields: Mapping[str, object]) -> HumiditySetup:
        return cls(
            integer_field(fields, "humidity_mode_setup"),
            integer_field(fields, "dehumidity_mode_setup"),
        )

    def enabled(self, target: ThermostatTarget) -> bool | None:
        if target not in (ThermostatTarget.HUMIDIFY, ThermostatTarget.DEHUMIDIFY):
            msg = "not a humidity target"
            raise ValueError(msg)
        raw = (
            self.humidify_raw
            if target is ThermostatTarget.HUMIDIFY
            else self.dehumidify_raw
        )
        return None if raw in (None, 255) else bool(raw)
