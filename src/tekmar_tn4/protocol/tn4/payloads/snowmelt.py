"""Native snowmelt addresses, application profiles and ordered status pairs."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum, IntFlag

from .catalog import named
from .codec import Fields, Reader, fahrenheit, temp


class SnowmeltMessage(IntEnum):
    """Native snowmelt header IDs, independent of payload and controller model."""

    RELAY_STATUS = 0x174
    MASTER_STATUS = 0x175
    HEAT_DEMAND = 0x176
    CYCLE_START = 0x177
    MASTER_PRESENT = 0x178
    SEQUENCE_TYPE = 0x179
    PRIORITY = 0x17A
    SENSOR_STATUS = 0x17B
    SENSOR_REQUEST = 0x17C
    ZONE_LOG = 0x17D
    ZONE_STATUS = 0x17E
    ZONE_STATUS_REQUEST = 0x17F


SNOW_REPORT = SnowmeltMessage.ZONE_STATUS
SNOW_REQUEST = SnowmeltMessage.ZONE_STATUS_REQUEST
SNOW_SCAN_ROLE = 7
SNOW_SCAN_KEY = 0xFF
SNOW_BROADCAST_DESTINATION = 0xFF


class SnowmeltRole(IntEnum):
    ZONE = 1
    SENSOR = 2

    @property
    def maximum(self) -> int:
        return 12 if self is SnowmeltRole.ZONE else 24

    @classmethod
    def for_application(cls, application: int) -> SnowmeltRole:
        if application not in range(len(SnowmeltApplication)):
            msg = f"unknown snowmelt application {application}"
            raise ValueError(msg)
        return SnowmeltApplication(application).role


@dataclass(frozen=True, order=True, slots=True)
class SnowmeltAddress:
    """A configured one-based zone or sensor number, not a native node or group."""

    role: SnowmeltRole
    number: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.role, SnowmeltRole)
            or not 1 <= self.number <= self.role.maximum
        ):
            msg = "expected configured zone 1..12 or sensor 1..24"
            raise ValueError(msg)

    @property
    def request_byte(self) -> int:
        return (self.number - 1) << 3 | self.role

    @classmethod
    def from_report(cls, address: int) -> SnowmeltAddress | None:
        try:
            return cls(SnowmeltRole(address & 7), address >> 3)
        except ValueError:
            return None


class SnowmeltKey(IntEnum):
    WATER_DETECTION = 0x19
    HEAT_SEQUENCE = 0x1A
    OPERATING_STATE = 0x1B
    WARM_WEATHER_SHUTDOWN = 0x1C
    COLD_WEATHER_CUTOFF = 0x1D
    ZONE_TYPE = 0x1E
    ELECTRIC_OFF_TIME = 0x1F
    ZONE_ID = 0x20
    SENSOR_FLAGS = 0x21
    SLAB_TEMPERATURE = 0x22
    SLAB_SETPOINT = 0x23
    EDGE_TEMPERATURE = 0x24
    MELT_GROUP = 0x25
    STORM_GROUP = 0x26
    BOILER_OUTPUT = 0x27
    MIX_OUTPUT = 0x28
    PWM_OUTPUT = 0x29
    SYSTEM_PUMP = 0x2A
    ALERT_RELAY = 0x2B
    RETURN_TEMPERATURE = 0x2C
    SUPPLY_TEMPERATURE = 0x2D
    SUPPLY_TARGET = 0x2E
    KEEP_ALIVE = 0x2F
    MELTING_TIME = 0x30


# The 486 broadcasts these keys together to discover snowmelt status.
SNOW_BROADCAST_KEYS = bytes(
    (
        SnowmeltKey.WATER_DETECTION,
        SnowmeltKey.HEAT_SEQUENCE,
        SnowmeltKey.OPERATING_STATE,
        SnowmeltKey.WARM_WEATHER_SHUTDOWN,
        SnowmeltKey.COLD_WEATHER_CUTOFF,
        SnowmeltKey.SENSOR_FLAGS,
        SnowmeltKey.SLAB_TEMPERATURE,
        SnowmeltKey.SLAB_SETPOINT,
        SnowmeltKey.EDGE_TEMPERATURE,
        SnowmeltKey.BOILER_OUTPUT,
        SnowmeltKey.MIX_OUTPUT,
        SnowmeltKey.PWM_OUTPUT,
        SnowmeltKey.SYSTEM_PUMP,
        SnowmeltKey.ALERT_RELAY,
        SnowmeltKey.RETURN_TEMPERATURE,
        SnowmeltKey.SUPPLY_TEMPERATURE,
        SnowmeltKey.SUPPLY_TARGET,
        SnowmeltKey.MELTING_TIME,
    ),
)


class SnowmeltApplication(IntEnum):
    PWM = 0
    BOILER = 1
    MIXING = 2
    ELECTRIC = 3
    SENSOR_ONLY = 4
    BOILER_PWM = 5
    BOILER_MIXING = 6

    @property
    def role(self) -> SnowmeltRole:
        return (
            SnowmeltRole.SENSOR
            if self is SnowmeltApplication.SENSOR_ONLY
            else SnowmeltRole.ZONE
        )

    @property
    def status_keys(self) -> bytes:
        return _APPLICATION_KEYS[self]

    @property
    def control_writes_supported(self) -> bool:
        """Whether the client supports guarded controls for this application."""
        return self in (self.PWM, self.BOILER, self.MIXING, self.ELECTRIC)


_COMMON_STATUS_KEYS = bytes((SnowmeltKey.WATER_DETECTION, SnowmeltKey.SLAB_TEMPERATURE))
# SW 11's initial request keys. J1237G adds modes 5 and 6, but requests only
# the shared water detection and slab temperature keys for those modes.
_APPLICATION_KEYS = (
    bytes.fromhex("19 22 1b 23 2d 2a 29"),
    bytes.fromhex("19 22 1b 23 2d 2a 2e 27"),
    bytes.fromhex("19 22 1b 23 2d 2a 2e 28"),
    bytes.fromhex("19 22 1b 23 29"),
    _COMMON_STATUS_KEYS,
    _COMMON_STATUS_KEYS,
    _COMMON_STATUS_KEYS,
)
_WORDS = {
    0x19: "water_detect_state",
    0x1A: "heat_sequence_state",
    0x1C: "warm_weather_shutdown_state",
    0x1D: "cold_weather_cutoff_state",
    0x1E: "zone_type",
    0x1F: "electric_off_time_15s_ticks",
    0x20: "zone_id",
    0x21: "sensor_flags",
    0x25: "melt_group_id",
    0x26: "storm_group_id",
    0x27: "boiler_output_raw",
    0x28: "mix_output_raw",
    0x29: "pwm_output_raw",
    0x2A: "system_pump_contacts",
    0x2B: "alert_relay_contacts",
    0x2F: "keep_alive",
    0x30: "melting_time_minutes",
}
_TEMPERATURES = {
    0x22: "slab_temperature",
    0x23: "slab_setpoint",
    0x24: "edge_temperature",
    0x2C: "return_temperature",
    0x2D: "supply_temperature",
    0x2E: "supply_target",
}


class SnowmeltOperatingState(IntEnum):
    OFF = 1
    IDLE = 2
    STORM = 3
    MELTING = 4


class WaterDetection(IntEnum):
    ABSENT = 1
    DRY = 2
    WET = 3
    OPEN = 4
    SHORT = 5
    OVERHEATED = 6


class HeatSequence(IntEnum):
    UNAVAILABLE = 0
    OFF = 1
    CALLING = 2
    PREHEATING = 3
    RUNNING = 4
    SHED = 5


class SnowmeltSubstate(IntEnum):
    UNAVAILABLE = 0
    WARMING = 1
    RUNNING = 2
    ADDITIONAL_TIME = 3


class SnowmeltZoneType(IntEnum):
    UNAVAILABLE = 0
    INDEPENDENT = 1
    HYDRONIC = 2
    ELECTRIC = 3


class SnowmeltSwitch(IntEnum):
    UNAVAILABLE = 0
    ON = 1
    OFF = 0xFFFF


class SnowmeltSensorFlag(IntFlag):
    SELECT = 1 << 0
    OVERHEATED = 1 << 1
    NOT_HEATING = 1 << 2
    DRIFT = 1 << 3
    CENTER_OPEN = 1 << 4
    CENTER_SHORT = 1 << 5
    EDGE_OPEN = 1 << 6
    EDGE_SHORT = 1 << 7
    WATER_OPEN = 1 << 8
    WATER_SHORT = 1 << 9


_STATES: dict[int, type[IntEnum]] = {
    SnowmeltKey.WATER_DETECTION: WaterDetection,
    SnowmeltKey.HEAT_SEQUENCE: HeatSequence,
    SnowmeltKey.ZONE_TYPE: SnowmeltZoneType,
    SnowmeltKey.WARM_WEATHER_SHUTDOWN: SnowmeltSwitch,
    SnowmeltKey.COLD_WEATHER_CUTOFF: SnowmeltSwitch,
    SnowmeltKey.PWM_OUTPUT: SnowmeltSwitch,
    SnowmeltKey.SYSTEM_PUMP: SnowmeltSwitch,
    SnowmeltKey.ALERT_RELAY: SnowmeltSwitch,
}


def snowmelt_key_name(key: int, *, scan: bool = False) -> str | None:
    if scan and key == SNOW_SCAN_KEY:
        return "all_keys"
    if 1 <= key <= 24:
        return "command_status"
    return SnowmeltKey(key).name.lower() if key in SnowmeltKey else None


@dataclass(frozen=True, slots=True)
class SnowmeltPair:
    key: int
    raw: int

    @property
    def temperature_f(self) -> float | None:
        return fahrenheit(self.raw) if self.key in _TEMPERATURES else None

    @property
    def operating_state(self) -> SnowmeltOperatingState | None:
        if self.key == SnowmeltKey.OPERATING_STATE and self.raw >> 8 in range(1, 5):
            return SnowmeltOperatingState(self.raw >> 8)
        return None

    @property
    def water_detection(self) -> WaterDetection | None:
        if self.key == SnowmeltKey.WATER_DETECTION and self.raw in range(1, 7):
            return WaterDetection(self.raw)
        return None

    @property
    def sensor_flags(self) -> SnowmeltSensorFlag | None:
        if self.key != SnowmeltKey.SENSOR_FLAGS:
            return None
        return SnowmeltSensorFlag(self.raw)

    @property
    def switch_on(self) -> bool | None:
        """Zero is unavailable in the newer table, not a confirmed off contact."""
        if _STATES.get(self.key) is not SnowmeltSwitch:
            return None
        if self.raw in (SnowmeltSwitch.ON, SnowmeltSwitch.OFF):
            return self.raw == SnowmeltSwitch.ON
        return None

    @property
    def pump_on(self) -> bool | None:
        return self.switch_on if self.key == SnowmeltKey.SYSTEM_PUMP else None

    def unmapped_fields(self) -> tuple[str, ...]:
        if snowmelt_key_name(self.key) is None:
            return "key", "value_raw"
        if self.key == SnowmeltKey.OPERATING_STATE:
            unknown = []
            if self.raw >> 8 and self.operating_state is None:
                unknown.append("operating_state")
            if self.raw & 0xFF not in SnowmeltSubstate:
                unknown.append("operating_substate")
            return tuple(unknown)
        if (kind := _STATES.get(self.key)) and self.raw and self.raw not in kind:
            return (_WORDS[self.key],)
        if self.key == SnowmeltKey.SENSOR_FLAGS and self.raw >> len(SnowmeltSensorFlag):
            return ("sensor_reserved",)
        return ()

    def fields(self) -> Fields:
        if name := _TEMPERATURES.get(self.key):
            return temp(name, self.raw)
        if self.key == SnowmeltKey.OPERATING_STATE:
            # The substate may remain Running even while the zone is Off.
            state = self.raw >> 8
            values = named("operating_state", state, SnowmeltOperatingState)
            if not state:
                values["operating_state_name"] = "unavailable"
            return values | named(
                "operating_substate",
                self.raw & 0xFF,
                SnowmeltSubstate,
            )
        name = (
            "command_status"
            if 1 <= self.key <= 24
            else _WORDS.get(self.key, "value_raw")
        )
        fields: Fields = {name: self.raw}
        if kind := _STATES.get(self.key):
            fields = named(name, self.raw, kind)
            if kind is WaterDetection and not self.raw:
                fields[name + "_name"] = "unavailable"
        if (flags := self.sensor_flags) is not None:
            for label, flag in SnowmeltSensorFlag.__members__.items():
                fields["sensor_" + label.lower()] = int(bool(flags & flag))
            fields["sensor_reserved"] = self.raw >> len(SnowmeltSensorFlag)
        if (pump := self.pump_on) is not None:
            fields["system_pump_on"] = pump
        return fields


@dataclass(frozen=True, slots=True)
class SnowmeltReport:
    source_raw: int
    pairs: tuple[SnowmeltPair, ...]

    @classmethod
    def read(cls, reader: Reader) -> SnowmeltReport:
        address, count = reader.take(2)
        return cls(
            address,
            tuple(SnowmeltPair(reader.byte(), reader.word()) for _ in range(count)),
        )

    @property
    def address(self) -> SnowmeltAddress | None:
        return SnowmeltAddress.from_report(self.source_raw)

    def fields(self) -> Fields:
        fields: Fields = {
            "source_type": self.source_raw & 7,
            "source_id": self.source_raw >> 3,
            "pairs": len(self.pairs),
        }
        for i, pair in enumerate(self.pairs):
            fields[f"pair{i}_key"] = f"0x{pair.key:02x}"
            fields.update((f"pair{i}_{k}", v) for k, v in pair.fields().items())
        return fields
