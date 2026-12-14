"""Source-scoped native configuration and telemetry for one capture session."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Self

from tekmar_tn4._water_monitor import WaterMonitor
from tekmar_tn4.constants import TN4_PORTS
from tekmar_tn4.native_calendar import (
    SCHEDULE_BLOCKS,
    NativeCalendar,
    ScheduleBook,
    schedule_profile,
)
from tekmar_tn4.native_io import IoBook, IoDirectory, IoDirectoryRead
from tekmar_tn4.native_operating_policy import NativeOperatingPolicy
from tekmar_tn4.native_peer_link import PeerLinkCounters
from tekmar_tn4.native_plant_registers import (
    PLANT_REGISTERS,
    PlantRegisterBook,
    PlantRegisters,
    has_plant_registers,
)
from tekmar_tn4.native_schedule import ScheduleDirectory, SystemSchedule
from tekmar_tn4.native_setpoint import (
    SETPOINT_BLOCKS,
    NativeSetpointControl,
    SetpointBook,
)
from tekmar_tn4.native_snowmelt import (
    NativeSnowmelt,
    SnowmeltChannels,
    SnowmeltConfiguration,
)
from tekmar_tn4.native_targets import (
    ADJUSTMENT_BLOCKS,
    AdjustmentState,
    ThermostatAdjustments,
)
from tekmar_tn4.native_thermostat_equipment import (
    OUTPUT_RUNTIME_BLOCKS,
    ThermostatEquipment,
)
from tekmar_tn4.protocol.tn4 import (
    BlockKey,
    ReportObservation,
    Tn4Address,
    Tn4Frame,
    TruncatedPayload,
)
from tekmar_tn4.protocol.tn4.payloads import BLOCK_SELECTORS
from tekmar_tn4.protocol.tn4.payloads.catalog import FcMessage
from tekmar_tn4.protocol.tn4.payloads.climate import (
    AIR_GROUP_CONFIG,
    AIR_MASTER,
    AIR_MEMBER,
    HEATING_SETUP,
    MODE_BLOCKS,
    AirGroupTargets,
    AirStatus,
    AirTarget,
    ThermostatConfiguration,
)
from tekmar_tn4.protocol.tn4.payloads.faults import NetworkFault
from tekmar_tn4.protocol.tn4.payloads.io import IoEndpoint, IoType
from tekmar_tn4.protocol.tn4.payloads.layouts import MULTI_WEEK, OperatingPolicyBlock
from tekmar_tn4.protocol.tn4.payloads.line import (
    GroupReport,
    LineReportKind,
    ModeSyncMessage,
)
from tekmar_tn4.protocol.tn4.payloads.observations import FieldPayload
from tekmar_tn4.protocol.tn4.payloads.schedules import SCHEDULE_STATUS
from tekmar_tn4.protocol.tn4.payloads.sensors import (
    SENSOR_BLOCKS,
    SensorRole,
    SensorSlot,
    ThermostatSensors,
)
from tekmar_tn4.protocol.tn4.payloads.setpoint import SETPOINT_STATUS
from tekmar_tn4.protocol.tn4.payloads.snowmelt import SNOW_REPORT
from tekmar_tn4.protocol.tn4.payloads.thermostat import (
    FAN_STATUS,
    HUMIDITY_STATUS,
    SLAB_STATUS,
)
from tekmar_tn4.protocol.tn4.payloads.water import MASTER_PRESENT
from tekmar_tn4.protocol.tn4.queries import StatusRequest
from tekmar_tn4.raw import CaptureGap
from tekmar_tn4.water_topology import water_systems

from .identity import DeviceIdentity
from .routes import device_routes

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from tekmar_tn4._water_monitor import WaterSource
    from tekmar_tn4.native_schedule import NativeWeeklySchedule
    from tekmar_tn4.native_snowmelt import SnowmeltChannel
    from tekmar_tn4.native_status import NativeStatusBatch
    from tekmar_tn4.protocol.tn4.payloads.climate import (
        AirGroupConfiguration,
        AirReading,
    )
    from tekmar_tn4.protocol.tn4.payloads.io import IoReport
    from tekmar_tn4.protocol.tn4.payloads.line import LineValue
    from tekmar_tn4.raw import CaptureRecord
    from tekmar_tn4.water_topology import WaterSystem

    from .routes import NativeDeviceRoutes

BLOCK_REPORT = 0x2E7
BLOCK_UPDATE = 0x2DF
TAKING_ADDRESS = 0x3E7
_UPDATE_HEADER = 4
_OLD_ADDRESS = 2
_NODE = 31
_CLIMATE_BLOCKS = frozenset((*MODE_BLOCKS, *SENSOR_BLOCKS, *ADJUSTMENT_BLOCKS))


@dataclass(frozen=True, order=True, slots=True)
class Tn4Path:
    port: int
    subnet: int
    node: int

    def __post_init__(self) -> None:
        if self.port not in TN4_PORTS:
            msg = f"invalid tN4 port {self.port}"
            raise ValueError(msg)
        address = Tn4Address(self.subnet, self.node)
        object.__setattr__(self, "node", address.node & _NODE)

    @classmethod
    def from_frame(cls, frame: Tn4Frame) -> Self:
        return cls(frame.port, frame.subnet, frame.node)

    @property
    def address(self) -> Tn4Address:
        return Tn4Address(self.subnet, self.node)


@dataclass(frozen=True, slots=True)
class NativeFaultReport:
    path: Tn4Path
    fault: NetworkFault
    extension: bytes
    frame: Tn4Frame = field(compare=False, repr=False)


@dataclass(frozen=True, slots=True)
class NativeLineReport:
    """Last announcement from this source, not a consensus or a device setting."""

    path: Tn4Path
    kind: LineReportKind
    value: LineValue
    frame: Tn4Frame = field(compare=False, repr=False)
    payload: bytes = field(init=False, repr=False)

    def __post_init__(self) -> None:
        # Compare every payload byte, including unknown extensions, but not time.
        object.__setattr__(self, "payload", self.frame.message.payload)

    @property
    def group(self) -> int | None:
        return self.value.group if isinstance(self.value, GroupReport) else None


@dataclass(frozen=True, slots=True)
class NativeAirChannel:
    """One heat or cool reading and the exact frame that supplied it."""

    reading: AirReading
    frame: Tn4Frame = field(compare=False, repr=False)


@dataclass(frozen=True, slots=True)
class NativeAirChannels:
    """Latest samples from the same reporting path, group and role."""

    group: int
    master: bool
    heat: NativeAirChannel | None
    cool: NativeAirChannel | None

    @property
    def role(self) -> tuple[int, bool]:
        return self.group, self.master


def _merge_air_channels(
    air: AirStatus,
    frame: Tn4Frame,
    before: NativeAirChannels | None,
) -> NativeAirChannels:
    role = air.group, air.cycle is not None
    if before is None or before.role != role:
        before = NativeAirChannels(*role, None, None)
    return NativeAirChannels(
        *role,
        NativeAirChannel(air.heat, frame) if air.heat is not None else before.heat,
        NativeAirChannel(air.cool, frame) if air.cool is not None else before.cool,
    )


@dataclass(frozen=True, slots=True)
class NativeClimate:
    path: Tn4Path
    identity: DeviceIdentity
    setup: ThermostatConfiguration
    air: AirStatus | None
    active_air_target: AirTarget | None
    sensors: ThermostatSensors
    adjustments: ThermostatAdjustments
    equipment: ThermostatEquipment
    air_timestamp_ms: int | None = field(compare=False)
    air_group_configuration: AirGroupConfiguration | None = None
    air_channels: NativeAirChannels | None = None
    w1: IoReport | None = None

    @property
    def room_temperature_f(self) -> float | None:
        """Prefer air telemetry. A sole unambiguous onboard room input is a fallback."""
        if self.air is not None:
            for reading in (self.air.heat, self.air.cool):
                if reading is not None and reading.temperature_f is not None:
                    return reading.temperature_f
        rooms = [s for s in self.sensors.inputs if s.status_role is SensorRole.ROOM]
        if (
            len(rooms) == 1
            and rooms[0].slot is SensorSlot.ONBOARD
            and not rooms[0].conflict
        ):
            return rooms[0].current_f
        return None

    @property
    def heat_stage1_active(self) -> bool | None:
        """Prefer the identified local relay, not thermostat demand."""
        if self.w1 is not None:
            return self.w1.active
        relay = self.equipment.relay_status
        level = relay.value.heat_stage1 if relay else None
        return bool(level) if level is not None and level in range(101) else None


@dataclass(slots=True)
class _Peer:
    identity: DeviceIdentity | None = None
    fault: NativeFaultReport | None = None
    grouped: dict[tuple[int, int], Tn4Frame] = field(default_factory=dict)
    line: dict[tuple[LineReportKind, int | None], NativeLineReport] = field(
        default_factory=dict,
    )
    blocks: dict[BlockKey, Tn4Frame] = field(default_factory=dict)
    air: AirStatus | None = None
    active_air_target: AirTarget | None = None
    air_frame: Tn4Frame | None = None
    air_channels: NativeAirChannels | None = None
    air_group_configuration: AirGroupConfiguration | None = None
    heating_setup_revision: int = 0
    snow: SnowmeltChannels = field(default_factory=SnowmeltChannels)
    calendar: ScheduleBook = field(default_factory=ScheduleBook)
    outputs: AdjustmentState = field(default_factory=AdjustmentState)
    setpoint: SetpointBook = field(default_factory=SetpointBook)
    plant: PlantRegisterBook = field(default_factory=PlantRegisterBook)
    io: dict[IoEndpoint, IoBook] = field(default_factory=dict)

    def _w1(self, path: Tn4Path, model: str) -> IoReport | None:
        book = self.io.get(IoEndpoint(path.subnet, path.node))
        if not book or model not in {"532", "553"}:
            return None
        for channel in book.channels:
            sample = channel.sample
            if (
                sample.channel == 0
                and sample.kind is IoType.RELAY
                and (sample.label_text or "").strip().upper() == "W1"
            ):
                return sample
        return None

    def climate(self, path: Tn4Path) -> NativeClimate | None:
        identity = self.identity
        if (
            identity is None
            or (product := identity.product) is None
            or product.family != "thermostat"
        ):
            return None
        fields = {
            b: f.decoded
            for (b, s), f in self.blocks.items()
            if s is None and b in _CLIMATE_BLOCKS
        }
        sensors = ThermostatSensors.from_blocks(product, identity.z_number, fields)
        return NativeClimate(
            path,
            identity,
            ThermostatConfiguration.from_blocks(product, identity.z_number, fields),
            self.air,
            self.active_air_target,
            sensors,
            self.outputs.snapshot(product, sensors, fields),
            ThermostatEquipment.from_reports(self.blocks, self.plant.reports.values()),
            self.air_frame.timestamp_ms if self.air_frame else None,
            self.air_group_configuration,
            self.air_channels,
            self._w1(path, product.model),
        )


class Tn4State:
    """Retain reported values by path.

    on_invalidate discards derived data for an assignment on replacement, move,
    explicit forget or capture loss. Repeated compatible reports do not call it.
    """

    def __init__(
        self,
        paths: Iterable[Tn4Path] | None = None,
        *,
        on_invalidate: Callable[[Tn4Path], None] | None = None,
    ) -> None:
        self._on_invalidate = on_invalidate
        self._selected = None if paths is None else frozenset(paths)
        self._peers: defaultdict[Tn4Path, _Peer] = defaultdict(_Peer)
        self._moves: dict[Tn4Path, Tn4Path] = {}
        self._reidentify: set[Tn4Path] = set()
        self._unanswered_master_ports: set[int] = set()
        self._water = WaterMonitor()
        self._air_groups = AirGroupTargets()
        # Unselected masters can gate selected members across ports. Keep only
        # identification evidence for those other paths, not their telemetry.
        self._other_identities: dict[Tn4Path, DeviceIdentity | None] = {}

    @property
    def dropped(self) -> int:
        return self._water.dropped

    @property
    def water_sources(self) -> tuple[WaterSource, ...]:
        return self._water.sources

    def water_source(self, path: Tn4Path) -> WaterSource | None:
        return self._water.source(path.port, path.address)

    def has_master_announcement(self, port: int) -> bool:
        """Check for a MasterPresent map that includes the sender's full subnet."""
        return self._water.has_master_announcement(port)

    def master_subnets(self, port: int) -> tuple[int, ...]:
        """List distinct MasterPresent header subnets observed on a physical port."""
        return self._water.master_subnets(port)

    def port_subnets_checked(self, port: int) -> bool:
        """Return whether this capture has a header or a completed master probe."""
        return port in self._unanswered_master_ports or bool(self.master_subnets(port))

    def record_master_query(self, batch: NativeStatusBatch) -> bool:
        """Record a transmitted, unanswered query once its earlier trace is consumed."""
        port = batch.port
        if batch.query.kind is not StatusRequest.MASTER or port not in TN4_PORTS:
            msg = "expected a MasterQuery batch on a physical port"
            raise ValueError(msg)
        if (
            batch.reports
            or batch.tx_result is None
            or not batch.tx_result.completed_frame
            or self.port_subnets_checked(port)
        ):
            return False
        self._unanswered_master_ports.add(port)
        return True

    def device_routes(self, *, ports: Iterable[int]) -> tuple[NativeDeviceRoutes, ...]:
        """Resolve identified addresses in a caller-confirmed network scope."""
        scope = frozenset(ports)
        if not scope or not scope.issubset(TN4_PORTS):
            msg = "select at least one valid physical tN4 port"
            raise ValueError(msg)
        return device_routes(
            ((path, self.identity(path)) for path in self.paths),
            {port: self.master_subnets(port) for port in scope},
        )

    def water_systems(self, *, ports: Iterable[int]) -> tuple[WaterSystem, ...]:
        """Resolve advertised loops within a known shared physical network."""
        return water_systems(self.water_sources, ports=ports)

    def io_directory(
        self,
        path: Tn4Path,
        endpoint: IoEndpoint,
    ) -> IoDirectory | None:
        peer = self._peers.get(path)
        book = peer.io.get(endpoint) if peer else None
        return book.snapshot() if book else None

    def io_for(self, path: Tn4Path) -> tuple[IoDirectory, ...]:
        peer = self._peers.get(path)
        return tuple(peer.io[k].snapshot() for k in sorted(peer.io)) if peer else ()

    @property
    def io_directories(self) -> tuple[tuple[Tn4Path, IoDirectory], ...]:
        return tuple((p, d) for p in sorted(self._peers) for d in self.io_for(p))

    def reconcile_io(
        self,
        batch: NativeStatusBatch,
        *,
        before: IoDirectory | None,
        supplemental: tuple[NativeStatusBatch, ...] = (),
    ) -> bool:
        """Merge a completed exchange against the snapshot taken before sending."""
        if batch.query.kind is not StatusRequest.IO_DISCOVERY:
            msg = "expected an I/O discovery batch"
            raise ValueError(msg)
        if batch.peer is None or not batch.reports:
            return False
        path = Tn4Path(batch.port, batch.peer.subnet, batch.peer.node)
        if self._selected is not None and path not in self._selected:
            return False
        endpoint = IoEndpoint(*batch.query.payload)
        if before is not None and before.endpoint != endpoint:
            msg = "I/O discovery baseline belongs to a different endpoint"
            raise ValueError(msg)
        books = self._peers[path].io
        book = books.setdefault(endpoint, IoBook(endpoint))
        old = book.snapshot()
        book.reconcile(IoDirectoryRead(batch, supplemental), before)
        return book.snapshot() != old

    def plant_registers(self, path: Tn4Path) -> PlantRegisters | None:
        peer = self._peers.get(path)
        if peer is None:
            return None
        product = peer.identity.product if peer.identity else None
        if not has_plant_registers(product) and (
            not peer.plant.reports or (product and product.family == "thermostat")
        ):
            return None
        return peer.plant.snapshot(product, path.subnet, addressable=bool(path.node))

    def missing_plant_reads(self, path: Tn4Path) -> dict[BlockKey, int]:
        peer = self._peers.get(path)
        if peer is None or not path.node or peer.identity is None:
            return {}
        return peer.plant.missing(peer.identity.product, path.subnet)

    @property
    def plant_configurations(self) -> tuple[tuple[Tn4Path, PlantRegisters], ...]:
        return tuple(
            (p, v) for p in self.paths if (v := self.plant_registers(p)) is not None
        )

    def peer_link_counters(self, path: Tn4Path) -> PeerLinkCounters | None:
        """Project observed counter blocks without assuming peer support."""
        if peer := self._peers.get(path):
            return PeerLinkCounters.from_blocks(peer.blocks)
        return None

    @property
    def peer_links(self) -> tuple[tuple[Tn4Path, PeerLinkCounters], ...]:
        return tuple(
            (p, counters)
            for p in sorted(self._peers)
            if (counters := self.peer_link_counters(p)) is not None
        )

    def operating_policy(self, path: Tn4Path) -> NativeOperatingPolicy | None:
        """Return configured settings for this path, not the line's active state."""
        if peer := self._peers.get(path):
            return NativeOperatingPolicy.from_reports(peer.blocks)
        return None

    @property
    def operating_policies(
        self,
    ) -> tuple[tuple[Tn4Path, NativeOperatingPolicy], ...]:
        return tuple(
            (path, policy)
            for path in sorted(self._peers)
            if (policy := self.operating_policy(path)) is not None
        )

    @property
    def paths(self) -> tuple[Tn4Path, ...]:
        water = (
            Tn4Path(w.port, w.address.subnet, w.address.node)
            for w in self.water_sources
        )
        return tuple(sorted(self._peers.keys() | set(water)))

    def _discard_peer(self, path: Tn4Path) -> _Peer | None:
        self._air_groups.role(path, None)
        self._other_identities.pop(path, None)
        peer = self._peers.pop(path, None)
        if self._on_invalidate is not None:
            self._on_invalidate(path)
        return peer

    def forget(self, path: Tn4Path) -> bool:
        """Invalidate one path without recording a capture loss."""
        self._reidentify.add(path)
        self._moves.pop(path, None)
        peer = self._discard_peer(path)
        water = self._water.forget(path.port, path.address)
        if path.port in self._unanswered_master_ports and not any(
            p.port == path.port for p in self.paths
        ):
            self._unanswered_master_ports.remove(path.port)
        return peer is not None or water

    @property
    def thermostats(self) -> tuple[NativeClimate, ...]:
        return tuple(t for p in self.paths if (t := self.climate(p)) is not None)

    def climate(self, path: Tn4Path) -> NativeClimate | None:
        return peer.climate(path) if (peer := self._peers.get(path)) else None

    def missing_sensor_reads(self, path: Tn4Path) -> dict[BlockKey, int]:
        """Cataloged thermostat input blocks not yet observed for this assignment."""
        peer = self._peers.get(path)
        if not path.node or not peer or not peer.identity:
            return {}
        product = peer.identity.product
        if product is None or product.family != "thermostat":
            return {}
        return {
            (block, None): peer.outputs.revisions.get(block, 0)
            for block in SENSOR_BLOCKS
            if block in product.candidate_blocks and (block, None) not in peer.blocks
        }

    def setpoint_control(self, path: Tn4Path) -> NativeSetpointControl | None:
        peer = self._peers.get(path)
        return peer.setpoint.snapshot(path, peer.identity) if peer else None

    @property
    def setpoint_controls(self) -> tuple[NativeSetpointControl, ...]:
        return tuple(
            s for p in self.paths if (s := self.setpoint_control(p)) is not None
        )

    def missing_setpoint_reads(self, path: Tn4Path) -> dict[BlockKey, int]:
        peer = self._peers.get(path)
        if not path.node or not peer or not peer.identity:
            return {}
        return peer.setpoint.missing(peer.identity.product)

    @property
    def snowmelt_devices(self) -> tuple[NativeSnowmelt, ...]:
        return tuple(s for p in self.paths if (s := self.snowmelt(p)) is not None)

    def snowmelt_channels(self, path: Tn4Path) -> tuple[SnowmeltChannel, ...]:
        """Return valid reports even without a known product or application."""
        return peer.snow.channels if (peer := self._peers.get(path)) else ()

    def snowmelt(self, path: Tn4Path) -> NativeSnowmelt | None:
        peer = self._peers.get(path)
        if peer is None or (identity := peer.identity) is None:
            return None
        if (
            product := identity.product
        ) is None or product.family != "snowmelt_control":
            return None
        return NativeSnowmelt(
            path,
            identity,
            SnowmeltConfiguration.from_blocks(peer.blocks),
            peer.snow.channels,
        )

    def schedule(self, path: Tn4Path) -> NativeCalendar | None:
        if peer := self._peers.get(path):
            return peer.calendar.snapshot(peer.identity, addressable=bool(path.node))
        return None

    @property
    def schedule_directory(self) -> ScheduleDirectory:
        return ScheduleDirectory(
            tuple(
                w
                for p in self.paths
                if (calendar := self.schedule(p)) is not None
                for w in calendar.schedules
            ),
        )

    def system_schedule(self, number: int, *, ports: Iterable[int]) -> SystemSchedule:
        """Resolve schedule ownership on identified paths in one known network."""
        scope = frozenset(ports)
        physical = self.schedule_directory.system(number, ports=scope)
        preferred = {r.address: r.preferred for r in self.device_routes(ports=scope)}

        def local(week: NativeWeeklySchedule) -> bool:
            path = Tn4Path.from_frame(week.config.setup)
            return path == preferred.get(path.address)

        masters = tuple(w for w in physical.masters if local(w))
        confirmed = {Tn4Path.from_frame(w.config.setup).address for w in masters}
        return SystemSchedule(
            number,
            masters,
            tuple(w for w in physical.members if local(w)),
            tuple(
                w
                for w in physical.masters
                if Tn4Path.from_frame(w.config.setup).address not in confirmed
            ),
        )

    def missing_schedule_reads(self, path: Tn4Path) -> dict[BlockKey, int]:
        peer = self._peers.get(path)
        if peer is None or not path.node:
            return {}
        return {
            k: peer.calendar.revisions.get(k, 0)
            for k in peer.calendar.missing(schedule_profile(peer.identity))
        }

    def block_revision(self, path: Tn4Path, key: BlockKey) -> int:
        peer = self._peers.get(path)
        if peer is None:
            return 0
        if key == (HEATING_SETUP, None):
            return peer.heating_setup_revision
        if key[0] in SETPOINT_BLOCKS:
            return peer.setpoint.revisions.get(key[0], 0)
        if key[0] in ADJUSTMENT_BLOCKS or key[0] in SENSOR_BLOCKS:
            return peer.outputs.revisions.get(key[0], 0)
        if key[0] in PLANT_REGISTERS:
            return peer.plant.revisions.get(key, 0)
        return peer.calendar.revisions.get(key, 0)

    def block(
        self,
        path: Tn4Path,
        block: int,
        selector: int | None = None,
    ) -> Tn4Frame | None:
        peer = self._peers.get(path)
        if peer and block in SETPOINT_BLOCKS:
            return peer.setpoint.reports.get(block) if selector is None else None
        if peer and block in SCHEDULE_BLOCKS:
            return peer.calendar.blocks.get((block, selector))
        if peer and block in PLANT_REGISTERS:
            sample = peer.plant.reports.get((block, selector))
            return sample.frame if sample else None
        return peer.blocks.get((block, selector)) if peer else None

    def air_frame(self, path: Tn4Path) -> Tn4Frame | None:
        return peer.air_frame if (peer := self._peers.get(path)) else None

    def air_status(self, path: Tn4Path) -> AirStatus | None:
        return peer.air if (peer := self._peers.get(path)) else None

    def air_channels(self, path: Tn4Path) -> NativeAirChannels | None:
        """Read both observed channels without inventing a sample for either one."""
        return peer.air_channels if (peer := self._peers.get(path)) else None

    def air_group_configuration(self, path: Tn4Path) -> AirGroupConfiguration | None:
        """Return the peer's latest role announcement, not its stored assignment."""
        return peer.air_group_configuration if (peer := self._peers.get(path)) else None

    def identity(self, path: Tn4Path) -> DeviceIdentity | None:
        return peer.identity if (peer := self._peers.get(path)) else None

    def fault_report(self, path: Tn4Path) -> NativeFaultReport | None:
        """Last fault announcement, including explicit clears; None is unknown."""
        return peer.fault if (peer := self._peers.get(path)) else None

    @property
    def fault_reports(self) -> tuple[NativeFaultReport, ...]:
        return tuple(f for p in sorted(self._peers) if (f := self._peers[p].fault))

    def line_report(
        self,
        path: Tn4Path,
        kind: LineReportKind,
        *,
        group: int | None = None,
    ) -> NativeLineReport | None:
        """Return the last observed report. SETPOINT_GROUP requires its wire group."""
        return peer.line.get((kind, group)) if (peer := self._peers.get(path)) else None

    def group_reports_for(self, path: Tn4Path) -> tuple[Tn4Frame, ...]:
        """Mode synchronization by group and FC member/master reports by subnet."""
        peer = self._peers.get(path)
        return tuple(peer.grouped[k] for k in sorted(peer.grouped)) if peer else ()

    def line_reports_for(self, path: Tn4Path) -> tuple[NativeLineReport, ...]:
        if peer := self._peers.get(path):
            return tuple(peer.line[key] for key in sorted(peer.line))
        return ()

    @property
    def line_reports(self) -> tuple[NativeLineReport, ...]:
        return tuple(r for p in sorted(self._peers) for r in self.line_reports_for(p))

    def _move(self, path: Tn4Path, data: bytes) -> tuple[Tn4Path, ...]:
        if len(data) < _OLD_ADDRESS:
            return ()
        previous = Tn4Path(path.port, data[0], data[1] & _NODE)
        if previous == path or (
            self._moves.get(path) == previous
            and previous not in self.paths
            and previous not in self._other_identities
        ):
            return ()
        changed = tuple(
            p for p in (previous, path) if self._selected is None or p in self._selected
        )
        self._reidentify.update(changed)
        for p in (previous, path):
            if p in changed:
                self._discard_peer(p)
            else:
                self._air_groups.role(p, None)
                self._other_identities.pop(p, None)
            self._moves.pop(p, None)
        self._moves[path] = previous
        return changed

    def _block(self, path: Tn4Path, frame: Tn4Frame) -> bool:
        message = frame.message
        data = message.payload
        report = message.block_report
        if report is None or not report.identifiable:
            return False
        block = report.block_id
        if message.block_slots is None:
            return False
        peer = self._peers[path]
        if not block:
            old = peer.identity
            identity = DeviceIdentity.from_report(message.identity_block, old)
            if (old and (identity is None or identity.merge(old) is None)) or (
                identity is not None and path in self._reidentify
            ):
                self._discard_peer(path)
                peer = self._peers[path]
            if identity is not None:
                self._reidentify.discard(path)
            elif old is not None:
                self._reidentify.add(path)
            peer.identity = identity
        key = report.key
        if block in SETPOINT_BLOCKS:
            return peer.setpoint.report(block, frame)
        if block in SCHEDULE_BLOCKS:
            return peer.calendar.report(key, frame)
        if block in PLANT_REGISTERS:
            changed = peer.plant.report(key, frame)
            if block not in _CLIMATE_BLOCKS:
                return changed
        before = peer.blocks.get(key)
        peer.blocks[key] = frame
        if before is not None:
            peer.snow.invalidate(block, before, frame)
            if before.message.payload != data and block in ADJUSTMENT_BLOCKS:
                identity = peer.identity
                peer.outputs.reconfigured(
                    block,
                    before,
                    frame,
                    peer.blocks,
                    identity.product if identity else None,
                    identity.z_number if identity else None,
                )
        return before is None or before.message.payload != data

    def _configuration_update(self, frame: Tn4Frame) -> tuple[Tn4Path, ...]:
        data = frame.message.payload
        if len(data) <= _UPDATE_HEADER:
            return ()
        block = int.from_bytes(data[2:4], "little")
        if (
            block not in SCHEDULE_BLOCKS
            and block not in ADJUSTMENT_BLOCKS
            and block not in PLANT_REGISTERS
            and block not in SETPOINT_BLOCKS
            and block not in OUTPUT_RUNTIME_BLOCKS
            and block not in OperatingPolicyBlock
        ) or isinstance(frame.message.observation, TruncatedPayload):
            return ()
        target = Tn4Path(frame.port, data[0], data[1] & _NODE)
        changed_water = self._water.observe(frame)
        peer = self._peers.get(target)
        if peer is None or not target.node:
            return (target,) if changed_water else ()
        if block in SETPOINT_BLOCKS:
            peer.setpoint.invalidate(block)
            return (target,)
        if block in OUTPUT_RUNTIME_BLOCKS or block in OperatingPolicyBlock:
            return (target,) if peer.blocks.pop((block, None), None) is not None else ()
        if block in PLANT_REGISTERS:
            spec = BLOCK_SELECTORS.get(block)
            selector = data[_UPDATE_HEADER] & spec.mask if spec else None
            peer.plant.invalidate((block, selector))
            peer.blocks.pop((block, selector), None)
            return (target,)
        if block in ADJUSTMENT_BLOCKS:
            if (
                not peer.identity
                or not peer.identity.product
                or peer.identity.product.family != "thermostat"
            ):
                return ()
            peer.outputs.update(block, peer.blocks)
            return (target,)
        selector = (
            (data[_UPDATE_HEADER] & BLOCK_SELECTORS[block].mask)
            if block in MULTI_WEEK
            else None
        )
        peer.calendar.invalidate_update((block, selector))
        return (target,)

    def _source_report(
        self,
        path: Tn4Path,
        record: Tn4Frame,
        io: IoReport | None,
    ) -> bool | None:
        if (value := record.line_value) is not None:
            peer = self._peers[path]
            report = NativeLineReport(
                path,
                LineReportKind(record.message_id),
                value,
                record,
            )
            key = report.kind, report.group
            previous = peer.line.get(key)
            peer.line[key] = report
            return previous != report
        observed = record.message.observation
        if record.message_id in (
            ModeSyncMessage.REPORT,
            FcMessage.MEMBER,
            FcMessage.MASTER,
        ) and isinstance(observed, FieldPayload):
            reports = self._peers[path].grouped
            selector = record.message_id, record.message.payload[0]
            prior = reports.get(selector)
            reports[selector] = record
            return prior is None or prior.message.payload != record.message.payload
        if isinstance(observed, ReportObservation) and isinstance(
            observed.value,
            NetworkFault,
        ):
            peer = self._peers[path]
            before = peer.fault
            peer.fault = NativeFaultReport(
                path,
                observed.value,
                observed.extension,
                record,
            )
            return before != peer.fault
        if (sample := io or record.io_report) is not None:
            peer = self._peers[path]
            book = peer.io.setdefault(sample.endpoint, IoBook(sample.endpoint))
            return book.observe(sample, record)
        return None

    def observe(self, record: CaptureRecord) -> tuple[Tn4Path, ...]:
        """Return changed paths. Equal samples refresh timestamps without notifying."""
        if isinstance(record, CaptureGap):
            changed = tuple(p for p in self.paths if record.affects(p.port))
            self._unanswered_master_ports = {
                p for p in self._unanswered_master_ports if not record.affects(p)
            }
            self._reidentify.update(
                p for p in self._selected or changed if record.affects(p.port)
            )
            for path in changed:
                self._discard_peer(path)
            self._moves = {
                path: old
                for path, old in self._moves.items()
                if not record.affects(path.port)
            }
            # A lost master report could change a group shared across wires.
            self._air_groups = AirGroupTargets()
            self._other_identities = {
                p: i
                for p, i in self._other_identities.items()
                if not record.affects(p.port)
            }
            self._water.observe(record)
            return changed
        if not isinstance(record, Tn4Frame) or not record.usable_for_state:
            return ()
        return self._report(record)

    def restore(
        self,
        record: Tn4Frame,
        *,
        io: IoReport | None = None,
    ) -> tuple[Tn4Path, ...]:
        """Apply a retained report with optional separately retained I/O metadata."""
        if not record.from_cache or record.message_id in (BLOCK_UPDATE, TAKING_ADDRESS):
            return ()
        return self._report(record, io)

    def _report(
        self,
        record: Tn4Frame,
        io: IoReport | None = None,
    ) -> tuple[Tn4Path, ...]:
        if record.message_id == BLOCK_UPDATE:
            return self._configuration_update(record)
        path = Tn4Path.from_frame(record)
        data = record.message.payload
        if record.message_id == TAKING_ADDRESS:
            moved = self._move(path, data)
            if moved:
                self._water.observe(record)
            return moved
        if record.message_id in (AIR_MASTER, AIR_MEMBER):
            return self._observe_air(path, record)
        if record.message_id == AIR_GROUP_CONFIG:
            return self._observe_air_group_configuration(path, record)
        if self._selected is not None and path not in self._selected:
            if record.message_id == BLOCK_REPORT and data.startswith(b"\x00\x00"):
                self._other_identity(path, record)
            return ()
        changed_water = self._water.observe(record)
        if changed_water and record.message_id == MASTER_PRESENT:
            self._unanswered_master_ports.discard(path.port)
        if (source_changed := self._source_report(path, record, io)) is not None:
            return (path,) if source_changed or changed_water else ()
        if record.message_id == BLOCK_REPORT:
            return (path,) if self._block(path, record) or changed_water else ()
        if record.message_id == SETPOINT_STATUS:
            setpoint = record.setpoint_status
            if setpoint is None:
                return ()
            peer = self._peers[path]
            product = peer.identity.product if peer.identity else None
            return (path,) if peer.setpoint.observe(setpoint, record, product) else ()
        if record.message_id in (FAN_STATUS, SLAB_STATUS, HUMIDITY_STATUS):
            output = record.thermostat_output
            if output is None:
                return ()
            peer = self._peers[path]
            return (path,) if peer.outputs.observe(output, record, peer.blocks) else ()
        if record.message_id == SCHEDULE_STATUS:
            status = record.schedule_status
            if status is None:
                return ()
            peer = self._peers[path]
            return (
                (path,)
                if peer.calendar.announce(
                    status,
                    record,
                    schedule_profile(peer.identity),
                )
                else ()
            )
        if record.message_id == SNOW_REPORT:
            report = record.snowmelt_report
            if report is None or (address := report.address) is None:
                return ()
            snow = self._peers[path].snow
            return (path,) if snow.update(record, address, report) else ()
        return (path,) if changed_water else ()

    def _other_identity(self, path: Tn4Path, record: Tn4Frame) -> None:
        if (report := record.message.identity_block) is None:
            return
        old = self._other_identities.get(path)
        new = DeviceIdentity.from_report(report, old)
        if old is not None and (new is None or new.merge(old) is None):
            self._air_groups.role(path, None)
        self._other_identities[path] = new

    def _observe_air_group_configuration(
        self,
        path: Tn4Path,
        record: Tn4Frame,
    ) -> tuple[Tn4Path, ...]:
        config = record.air_group_configuration
        if config is None:
            return ()
        group, master = config.role
        self._air_groups.role(path, group if master else None)
        if self._selected is not None and path not in self._selected:
            return ()
        peer = self._peers[path]
        previous = peer.air_group_configuration
        peer.air_group_configuration = config
        if config.role_changed(previous):
            peer.heating_setup_revision += 1
            if peer.air_channels is not None and peer.air_channels.role != config.role:
                peer.air_channels = None
                peer.air = None
                peer.air_frame = None
                peer.active_air_target = None
        return (path,) if config != previous else ()

    def _observe_air(
        self,
        path: Tn4Path,
        record: Tn4Frame,
    ) -> tuple[Tn4Path, ...]:
        air = record.message.report_as(AirStatus)
        if air is None:
            return ()
        target = self._air_groups.observe(air, path)
        # Unselected masters still supply the group code, not a public peer.
        if self._selected is not None and path not in self._selected:
            # A reoccupied source makes a subsequent identical move a new one.
            self._other_identities.setdefault(path, None)
            return ()
        peer = self._peers[path]
        if target is not None:
            peer.outputs.air(target, peer.blocks)
        channels = _merge_air_channels(air, record, peer.air_channels)
        changed_air = (
            peer.air != air
            or peer.active_air_target != target
            or peer.air_channels != channels
        )
        peer.air, peer.air_frame = air, record
        peer.air_channels = channels
        peer.active_air_target = target
        return (path,) if changed_air else ()
