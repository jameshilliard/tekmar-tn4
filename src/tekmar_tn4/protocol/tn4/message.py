"""tN4 bus addressing, messages and addressed block operations."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import time
from enum import IntFlag
from functools import cached_property
from types import MappingProxyType
from typing import TYPE_CHECKING, Self

from tekmar_tn4.constants import TN4_PORTS
from tekmar_tn4.units import celsius_to_degh, degh_to_celsius, fahrenheit_to_degh

from .payloads import (
    BLOCK_SELECTORS,
    H_UNAVAILABLE,
    MESSAGE_NAMES,
    SNOW_SLAB_TARGETS,
    SnowmeltBlock,
    decode_observation,
    observation_fields,
)
from .payloads.climate import AirGroupConfiguration
from .payloads.codec import require_type
from .payloads.faults import NetworkFault
from .payloads.io import IoReport
from .payloads.line import (
    CLOCK_REPORT,
    GROUP_UPDATE,
    ZONE_ADJUSTMENT,
    ClockReport,
    GroupReport,
    LineValue,
    ZoneSyncAdjustment,
    as_line_report,
    group_command,
)
from .payloads.observations import (
    BLOCK_REPORT,
    AmbiguousBlock,
    BlockReportHeader,
    BlockSlots,
    HumidityObservation,
    IdentityBlock,
    ReportObservation,
    Tn4Observation,
    TruncatedPayload,
)
from .payloads.plant import (
    MIXING_UPDATE,
    MixingUpdate,
    PlantOutput,
)
from .payloads.scenes import SCENE_REPORT, NativeScene, SceneReport
from .payloads.schedules import (
    ScheduleEvent,
    ScheduleProfile,
    ScheduleStatus,
)
from .payloads.service import (
    CALIBRATION_MODE,
    CYCLE_LENGTH_REQUEST,
    NETWORK_TEST_MODE,
    NETWORK_TEST_TIME,
)
from .payloads.setpoint import SetpointStatus
from .payloads.snowmelt import (
    SNOW_BROADCAST_DESTINATION,
    SNOW_BROADCAST_KEYS,
    SnowmeltReport,
)
from .payloads.thermostat import (
    FanDuctStatus,
    HumidityStatus,
    SlabStatus,
)
from .payloads.water import StageCommand, StageSelection
from .queries import NativeStatusQuery, StatusRequest

TN4_MESSAGE_NAMES = MappingProxyType(MESSAGE_NAMES)

if TYPE_CHECKING:
    from calendar import Day
    from datetime import datetime

    from .payloads.observations import ReportValue

_HEADER = 4
_MAX_PAYLOAD = 63
_BLOCK_NODE_MASK = 0x1F
_BLOCK_REQUEST_PREFIX = 7
_BLOCK_UPDATE_PREFIX = 4
_REQUEST = 0x2D7
_UPDATE = 0x2DF
_BLOCK_HEADER = 3
_WORD_MASK = 0b11
_SINGLE = 0x10
_MULTI = 0x38
_DAYS = 7
_DISABLED = 144
_UNIDENTIFIED_SCHEDULE = ScheduleProfile(None, None)


def _uint(value: int, width: int) -> int:
    if not 0 <= value < 1 << width:
        msg = f"{value} does not fit a {width}-bit unsigned field"
        raise ValueError(msg)
    return value


@dataclass(frozen=True, slots=True)
class Tn4Address:
    """Subnet and six-bit wire node, not the decimal tRPC device address."""

    subnet: int
    node: int

    def __post_init__(self) -> None:
        _uint(self.subnet, 8)
        _uint(self.node, 6)

    @property
    def block_node(self) -> int:
        """Five-bit destination used by addressed tN4 reads and writes."""
        index = self.node & 31
        if not index:
            msg = "node zero cannot be selected for an addressed block"
            raise ValueError(msg)
        return index

    def request_mask(self) -> int:
        return 1 << (self.block_node - 1)

    def tha_address(self, port: int) -> int | None:
        """Return the display address for a device node, not evidence of inventory."""
        if port not in TN4_PORTS:
            msg = f"No physical tN4 port {port}"
            raise ValueError(msg)
        node = self.node & 31
        if node not in range(1, 25):
            return None
        return port * 1000 + (self.subnet & 7) * 100 + 25 - node


@dataclass(frozen=True, slots=True)
class Tn4Targets:
    """A block request can address any subset of nodes 1..31 on one subnet."""

    subnet: int
    mask: int = (1 << 31) - 1

    def __post_init__(self) -> None:
        _uint(self.subnet, 8)
        _uint(self.mask, 31)
        if not self.mask:
            msg = "a block request must select at least one node"
            raise ValueError(msg)

    def request_mask(self) -> int:
        return self.mask


def native_body_size(body: bytes) -> int:
    """Return the declared native size, or the header size for a short read."""
    return _HEADER + (body[_HEADER - 1] & _MAX_PAYLOAD if len(body) >= _HEADER else 0)


@dataclass(frozen=True)
class Tn4Message:
    message_id: int
    source: Tn4Address
    payload: bytes
    priority: int = 1

    def __post_init__(self) -> None:
        _uint(self.message_id, 10)
        _uint(self.priority, 2)
        _uint(len(self.payload), 6)

    def to_bytes(self) -> bytes:
        header = (
            self.priority << 30
            | self.message_id << 20
            | self.source.subnet << 12
            | self.source.node << 6
            | len(self.payload)
        )
        return header.to_bytes(_HEADER, "big") + self.payload

    @classmethod
    def from_bytes(cls, body: bytes) -> Self:
        header = int.from_bytes(body[:_HEADER], "big")
        if len(body) != native_body_size(body):
            msg = "native body length does not match its header"
            raise ValueError(msg)
        return cls(
            header >> 20 & 1023,
            Tn4Address(header >> 12 & 255, header >> 6 & 63),
            body[_HEADER:],
            header >> 30,
        )

    @classmethod
    def request_status(cls, query: NativeStatusQuery, *, source: Tn4Address) -> Self:
        """Build a read-only status request at the 483 gateway's native priority."""
        return cls(query.kind, source, query.payload, priority=0)

    @classmethod
    def stage_command(
        cls,
        command: StageCommand,
        selection: StageSelection,
        *,
        source: Tn4Address,
        priority: int,
    ) -> Self:
        """Build one native stage command without sending it or assuming a response."""
        require_type(command, StageCommand)
        return cls(command, source, selection.payload, priority)

    @classmethod
    def calibration_mode(
        cls,
        mode: int,
        *,
        source: Tn4Address,
        priority: int,
    ) -> Self:
        """Encode the reported wire mode value; do not assume a device supports it."""
        return cls(CALIBRATION_MODE, source, bytes([_uint(mode, 8)]), priority)

    @classmethod
    def cycle_length_request(
        cls,
        air_group_id: int,
        requested_length_raw: int,
        *,
        source: Tn4Address,
        priority: int,
    ) -> Self:
        """Build a cycle request with an air-group ID, not a destination node."""
        payload = bytes((_uint(air_group_id, 8), _uint(requested_length_raw, 8)))
        return cls(CYCLE_LENGTH_REQUEST, source, payload, priority)

    @classmethod
    def network_test_mode(
        cls,
        mode: int,
        expected_duration_raw: int,
        *,
        source: Tn4Address,
        priority: int,
    ) -> Self:
        """Build a network test frame with the original duration word."""
        payload = bytes([_uint(mode, 8)]) + _uint(expected_duration_raw, 16).to_bytes(
            2,
            "little",
        )
        return cls(NETWORK_TEST_MODE, source, payload, priority)

    @classmethod
    def network_test_time(
        cls,
        additional_time_raw: int,
        *,
        source: Tn4Address,
        priority: int,
    ) -> Self:
        """Build a network test extension using the wire time word."""
        payload = _uint(additional_time_raw, 16).to_bytes(2, "little")
        return cls(NETWORK_TEST_TIME, source, payload, priority)

    @classmethod
    def mixing_module_update(
        cls,
        *,
        source: Tn4Address,
        priority: int,
        output_mode: int,
        cooling_logic: bool,
        clear_error: bool,
        target_raw: int,
        target_pump_output: int,
    ) -> Self:
        """Build the three-byte mixing command without guessing a motor-speed byte."""
        high, low = divmod(_uint(target_raw, 10), 256)
        packed = (
            _uint(output_mode, 2)
            | _uint(cooling_logic, 1) << 2
            | _uint(clear_error, 1) << 3
            | high << 6
        )
        payload = bytes((packed, low, _uint(target_pump_output, 8)))
        return cls(MIXING_UPDATE, source, payload, priority)

    @classmethod
    def scene_report(cls, scene: NativeScene, *, source: Tn4Address) -> Self:
        """Announce a scene to one line at the 483's priority and duration."""
        require_type(scene, NativeScene)
        return cls(SCENE_REPORT, source, scene.payload(), priority=0)

    @classmethod
    def request_clock(cls, *, source: Tn4Address) -> Self:
        """Ask for a native clock report on one line, not for a gateway clock."""
        return cls.request_status(NativeStatusQuery(StatusRequest.CLOCK), source=source)

    @classmethod
    def clock_report(
        cls,
        value: datetime,
        *,
        source: Tn4Address,
        dst: bool | None = None,
        dst_mode: int | None = None,
        priority: int = 1,
    ) -> Self:
        """Encode local civil time. Priority 1 matches the stock 482 broadcast."""
        report = ClockReport.from_wall_time(value, dst=dst, dst_mode=dst_mode)
        return cls(CLOCK_REPORT, source, report.payload, priority)

    @classmethod
    def setpoint_group(
        cls,
        group_id: int,
        *,
        enabled: bool,
        source: Tn4Address,
        priority: int = 1,
    ) -> Self:
        """Build a native group update for a single Raw port; no destination node."""
        return cls(
            GROUP_UPDATE,
            source,
            group_command(group_id, enabled=enabled),
            priority,
        )

    @classmethod
    def zone_sync(
        cls,
        adjustment: ZoneSyncAdjustment,
        *,
        source: Tn4Address,
    ) -> Self:
        """Announce all three zone settings in the 483 test-settings layout."""
        return cls(ZONE_ADJUSTMENT, source, adjustment.payload, priority=0)

    @classmethod
    def request_snowmelt_status(
        cls,
        *,
        source: Tn4Address,
        zone_type: int,
        zone_id: int,
        keys: bytes,
    ) -> Self:
        """Low-level 17F encoder: zone_id is the zero-based *wire* destination."""
        destination = _uint(zone_id, 5) << 3 | _uint(zone_type, 3)
        return cls(
            StatusRequest.SNOWMELT,
            source,
            bytes([destination, _uint(len(keys), 6)]) + keys,
            priority=0,
        )

    @classmethod
    def request_snowmelt_broadcast(cls, *, source: Tn4Address) -> Self:
        """Build the 486's read-only all-zone 17F request for a Raw stream.

        Replies may come from multiple peers; the single-peer status collector
        cannot determine when the full broadcast has answered.
        """
        return cls(
            StatusRequest.SNOWMELT,
            source,
            bytes((SNOW_BROADCAST_DESTINATION, len(SNOW_BROADCAST_KEYS)))
            + SNOW_BROADCAST_KEYS,
            priority=0,
        )

    @classmethod
    def request_block(
        cls,
        block_id: int,
        *,
        source: Tn4Address,
        target: Tn4Address | Tn4Targets,
        argument: int | None = None,
    ) -> Self:
        payload = (
            _uint(block_id, 16).to_bytes(2, "little")
            + bytes([target.subnet])
            + target.request_mask().to_bytes(4, "little")
        )
        if argument is not None:
            payload += _uint(argument, 32).to_bytes(4, "little")
        return cls(_REQUEST, source, payload)

    @classmethod
    def update_block(
        cls,
        block_id: int,
        data: bytes,
        *,
        source: Tn4Address,
        target: Tn4Address,
    ) -> Self:
        destination = bytes((target.subnet, target.block_node))
        block = _uint(block_id, 16).to_bytes(2, "little")
        return cls(_UPDATE, source, destination + block + data)

    @property
    def name(self) -> str | None:
        """Return the native header type name even when its payload is opaque."""
        return MESSAGE_NAMES.get(self.message_id)

    @property
    def stage_selection(self) -> StageSelection | None:
        """Stage/purge/override targets, not a report of the device output."""
        if self.message_id not in StageCommand:
            return None
        return self.report_as(StageSelection)

    @property
    def destination_nodes(self) -> tuple[Tn4Address, ...] | None:
        """Explicit native node targets in wire order, or None if not established."""
        data = self.payload
        if self.message_id == _REQUEST and len(data) >= _BLOCK_REQUEST_PREFIX:
            mask = int.from_bytes(data[3:_BLOCK_REQUEST_PREFIX], "little")
            return tuple(
                Tn4Address(data[2], i + 1)
                for i in range(_BLOCK_NODE_MASK)
                if mask & (1 << i)
            )
        if self.message_id == _UPDATE and len(data) >= _BLOCK_UPDATE_PREFIX:
            node = data[1] & _BLOCK_NODE_MASK
            return (Tn4Address(data[0], node),) if node else None
        if (selection := self.stage_selection) is not None:
            return tuple(Tn4Address(selection.subnet, n) for n in selection.nodes)
        return None

    @property
    def decoded(self) -> dict[str, str | int | float]:
        return observation_fields(self.observation)

    @cached_property
    def observation(self) -> Tn4Observation:
        """Decode on first use; capture and forwarding need only the original bytes."""
        return decode_observation(self.message_id, self.payload)

    @property
    def report_value(self) -> ReportValue | None:
        observed = self.observation
        if isinstance(observed, HumidityObservation):
            return observed.status
        return observed.value if isinstance(observed, ReportObservation) else None

    def report_as[T](self, kind: type[T]) -> T | None:
        value = self.report_value
        return value if isinstance(value, kind) else None

    @property
    def block_report(self) -> BlockReportHeader | None:
        if self.message_id != BLOCK_REPORT:
            return None
        value = self.observation
        if isinstance(value, IdentityBlock):
            return value.slots.header
        if isinstance(value, (BlockSlots, AmbiguousBlock, TruncatedPayload)):
            return value.header
        return None

    @property
    def identity_block(self) -> IdentityBlock | None:
        value = self.observation
        return value if isinstance(value, IdentityBlock) else None

    @property
    def block_slots(self) -> BlockSlots | None:
        """Only unambiguous, fully received slot data is usable for state."""
        if self.message_id != BLOCK_REPORT:
            return None
        value = self.observation
        if isinstance(value, IdentityBlock):
            return value.slots
        return value if isinstance(value, BlockSlots) else None


class RxFlag(IntFlag):
    ACK = 1
    EARLY_START = 2
    LOCAL_ECHO = 4


@dataclass(frozen=True, slots=True)
class Tn4Frame:
    port: int
    timestamp_ms: int
    body: bytes
    # Connection-local receive order; zero for frames constructed outside a stream.
    capture_index: int = field(default=0, kw_only=True, compare=False, repr=False)
    # Base captures and synthesized frames do not carry these observations.
    rx_flags: RxFlag | None = field(default=None, kw_only=True, compare=False)
    # A normalized directory observation has no physical capture or wire timing.
    from_cache: bool = field(default=False, kw_only=True, repr=False)
    message: Tn4Message = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "message", Tn4Message.from_bytes(self.body))

    @property
    def usable_for_state(self) -> bool:
        """Only usable live observations can supply readback or edit evidence."""
        return not self.from_cache and (
            self.rx_flags is None or not (int(self.rx_flags) & ~int(RxFlag.ACK))
        )

    def same_block_report(self, other: Tn4Frame) -> bool:
        """Compare usable peer report bytes and physical port, not capture metadata."""
        return (
            self.usable_for_state
            and other.usable_for_state
            and self.message.block_slots is not None
            and self.port == other.port
            and self.body == other.body
        )

    @property
    def message_id(self) -> int:
        return self.message.message_id

    @property
    def subnet(self) -> int:
        return self.message.source.subnet

    @property
    def node(self) -> int:
        return self.message.source.node

    @property
    def decoded(self) -> dict[str, str | int | float]:
        return self.message.decoded

    @property
    def clock(self) -> ClockReport | None:
        return self.message.report_as(ClockReport)

    @property
    def group_report(self) -> GroupReport | None:
        return self.message.report_as(GroupReport)

    @property
    def line_value(self) -> LineValue | None:
        """A line announcement, including possible self echoes, not peer acceptance."""
        return as_line_report(self.message.report_value)

    @property
    def network_fault(self) -> NetworkFault | None:
        return self.message.report_as(NetworkFault)

    @property
    def setpoint_status(self) -> SetpointStatus | None:
        return self.message.report_as(SetpointStatus)

    @property
    def io_report(self) -> IoReport | None:
        """An observed value; I/O requests and short reports are not samples."""
        return self.message.report_as(IoReport)

    @property
    def schedule_status(self) -> ScheduleStatus | None:
        return self.message.report_as(ScheduleStatus)

    @property
    def air_group_configuration(self) -> AirGroupConfiguration | None:
        """The peer's announced role, independent of addressed thermostat setup."""
        return self.message.report_as(AirGroupConfiguration)

    @property
    def plant_output(self) -> PlantOutput | None:
        return self.message.report_as(PlantOutput)

    @property
    def mixing_update(self) -> MixingUpdate | None:
        """A requested output, not a report from the controlled actuator."""
        return self.message.report_as(MixingUpdate)

    @property
    def thermostat_output(self) -> FanDuctStatus | SlabStatus | HumidityStatus | None:
        output = self.message.report_value
        return (
            output
            if isinstance(output, (FanDuctStatus, SlabStatus, HumidityStatus))
            else None
        )

    @property
    def snowmelt_report(self) -> SnowmeltReport | None:
        """Return all declared pairs in wire order; leave extensions in the frame."""
        return self.message.report_as(SnowmeltReport)

    @property
    def scene_report(self) -> SceneReport | None:
        """An observed announcement, possibly our own echo, not device state."""
        return self.message.report_as(SceneReport)


@dataclass(frozen=True, slots=True)
class Tn4BlockQuery:
    """An addressed read with a known selector layout, independent of the host port."""

    target: Tn4Address | Tn4Targets
    block_id: int
    selector: int | None = None

    def __post_init__(self) -> None:
        self.target.request_mask()
        _uint(self.block_id, 16)
        spec = BLOCK_SELECTORS.get(self.block_id)
        if spec is None:
            if self.selector is not None:
                msg = f"block {self.block_id:#x} has no known selector"
                raise ValueError(msg)
        elif self.selector is None or not 0 <= self.selector <= spec.mask:
            msg = f"block {self.block_id:#x} requires {spec.field} in 0..{spec.mask}"
            raise ValueError(msg)

    def request(self, source: Tn4Address) -> Tn4Message:
        return Tn4Message.request_block(
            self.block_id,
            source=source,
            target=self.target,
            argument=self.selector or 0,
        )

    def request_compact(self, source: Tn4Address) -> Tn4Message:
        """Build a 486-style poll; only verified short selector layouts are allowed."""
        if self.selector is None:
            tail = b"\x00"
        elif (width := BLOCK_SELECTORS[self.block_id].compact_width) is not None:
            tail = self.selector.to_bytes(width, "little")
        else:
            msg = f"no verified compact selector for block {self.block_id:#x}"
            raise ValueError(msg)
        prefix = Tn4Message.request_block(
            self.block_id,
            source=source,
            target=self.target,
        )
        return replace(prefix, payload=prefix.payload + tail)

    def matches(self, message: Tn4Message) -> bool:
        """Match the reporting node and payload; the stream checks the physical port."""
        report = message.block_report
        node = message.source.node & 31
        if (
            report is None
            or report.block_id != self.block_id
            or message.source.subnet != self.target.subnet
            or not node
            or not (self.target.request_mask() & (1 << (node - 1)))
        ):
            return False
        if not isinstance(message.observation, (BlockSlots, IdentityBlock)):
            return False
        return self.selector is None or report.selector == self.selector


@dataclass(frozen=True, slots=True)
class SnowmeltSetpoint:
    """One complete native slab target report; changing it does not enable a group."""

    port: int
    target: Tn4Address
    block: SnowmeltBlock
    raw: int

    def __post_init__(self) -> None:
        if self.block not in SNOW_SLAB_TARGETS or self.port not in TN4_PORTS:
            msg = "expected a melt, idle or storm target on a physical port"
            raise ValueError(msg)
        self.target.request_mask()
        _uint(self.raw, 16)

    @classmethod
    def from_frame(cls, frame: Tn4Frame) -> Self:
        data = frame.message.payload
        if (
            frame.message_id != BLOCK_REPORT
            or len(data) != _BLOCK_HEADER + 2
            or data[2] != _WORD_MASK
        ):
            msg = "expected a complete, unextended snowmelt setpoint block report"
            raise ValueError(msg)
        return cls(
            frame.port,
            frame.message.source,
            SnowmeltBlock(int.from_bytes(data[:2], "little")),
            int.from_bytes(data[_BLOCK_HEADER:], "little"),
        )

    @property
    def supports_off(self) -> bool:
        return self.block != SnowmeltBlock.MELT_SETPOINT

    @property
    def is_off(self) -> bool:
        return self.raw == 0 and self.supports_off

    @property
    def bounds_celsius(self) -> tuple[float, float]:
        """Published Celsius menu range for the 654, 670 and 671 slab targets."""
        return (-6.5 if self.supports_off else 0.0), 35.0

    @property
    def bounds_fahrenheit(self) -> tuple[float, float]:
        """Published Fahrenheit menu endpoints, not a conversion of the Celsius menu."""
        return (20.0 if self.supports_off else 32.0), 95.0

    def _in_range(self, raw: int) -> bool:
        low, high = self.bounds_fahrenheit
        return fahrenheit_to_degh(low) <= raw <= fahrenheit_to_degh(high)

    @property
    def has_temperature(self) -> bool:
        """Whether the stored word is an in-range temperature, as opposed to Off."""
        return self._in_range(self.raw)

    @property
    def celsius(self) -> float | None:
        if not self.raw or self.raw in H_UNAVAILABLE:
            return None
        return degh_to_celsius(self.raw)

    def encode_celsius(self, value: float | None) -> int:
        """Encode a temperature or explicit Off without building a frame."""
        if value is None:
            if not self.supports_off:
                msg = "the melt slab target has no Off setting"
                raise ValueError(msg)
            return 0
        if isinstance(value, bool):
            msg = "expected a slab temperature in Celsius"
            raise TypeError(msg)
        raw = celsius_to_degh(value)
        if not self._in_range(raw):
            msg = "slab temperature is outside the documented target range"
            raise ValueError(msg)
        return raw

    def update_celsius(
        self,
        value: float | None,
        *,
        source: Tn4Address,
    ) -> Tn4Message:
        return Tn4Message.update_block(
            self.block,
            self.encode_celsius(value).to_bytes(2, "little"),
            source=source,
            target=self.target,
        )


def schedule_slot(value: time | None) -> int:
    """Encode a ten-minute local time, or the device's disabled-event value."""
    if value is None:
        return _DISABLED
    if (
        value.tzinfo is not None
        or value.second
        or value.microsecond
        or value.minute % 10
    ):
        msg = "expected a local time on a ten-minute boundary"
        raise ValueError(msg)
    return value.hour * 6 + value.minute // 10


def schedule_time(raw: int) -> time | None:
    if raw == _DISABLED:
        return None
    if not 0 <= raw < _DISABLED:
        msg = f"undefined schedule time byte {raw:#04x}"
        raise ValueError(msg)
    return time(raw // 6, raw % 6 * 10)


@dataclass(frozen=True, slots=True)
class WeeklyEvent:
    """One complete reported weekly event block, not a whole device schedule."""

    port: int
    target: Tn4Address
    event: ScheduleEvent
    days: bytes
    selector: int | None = None
    profile: ScheduleProfile = _UNIDENTIFIED_SCHEDULE

    def __post_init__(self) -> None:
        if len(self.days) != _DAYS:
            msg = "a weekly event requires seven day values"
            raise ValueError(msg)
        if self.selector is not None:
            _uint(self.selector, 8)
        self.profile.wire_day(self.block_id, 0)

    @classmethod
    def from_frame(
        cls,
        frame: Tn4Frame,
        *,
        profile: ScheduleProfile = _UNIDENTIFIED_SCHEDULE,
    ) -> Self:
        message = frame.message
        block = int.from_bytes(message.payload[:2], "little")
        multi = block in range(_MULTI, _MULTI + len(ScheduleEvent))
        if message.message_id != BLOCK_REPORT or not (
            multi or block in range(_SINGLE, _SINGLE + len(ScheduleEvent))
        ):
            msg = "expected a weekly event block report"
            raise ValueError(msg)
        width = _DAYS + int(multi)
        if len(message.payload) != 3 + width or message.payload[2] != (1 << width) - 1:
            msg = "cannot edit an incomplete or extended weekly event block"
            raise ValueError(msg)
        wire_days = message.payload[-_DAYS:]
        return cls(
            frame.port,
            message.source,
            ScheduleEvent(block & 3),
            bytes(wire_days[profile.wire_day(block, i)] for i in range(_DAYS)),
            message.payload[3] if multi else None,
            profile,
        )

    @property
    def block_id(self) -> int:
        return (_SINGLE if self.selector is None else _MULTI) + self.event

    def time_on(self, day: Day) -> time | None:
        return schedule_time(self.days[day])

    def with_time(self, day: Day, value: time | None) -> Self:
        days = bytearray(self.days)
        days[day] = schedule_slot(value)
        return replace(self, days=bytes(days))

    def request(self, source: Tn4Address) -> Tn4Message:
        return Tn4Message.request_block(
            self.block_id,
            source=source,
            target=self.target,
            argument=None if self.selector is None else self.selector & 7,
        )

    def update(self, source: Tn4Address) -> Tn4Message:
        prefix = b"" if self.selector is None else bytes([self.selector])
        wire = bytearray(_DAYS)
        for day, raw in enumerate(self.days):
            wire[self.profile.wire_day(self.block_id, day)] = raw
        return Tn4Message.update_block(
            self.block_id,
            prefix + bytes(wire),
            source=source,
            target=self.target,
        )
