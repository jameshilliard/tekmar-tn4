"""Observe native boiler, mixing and tank telemetry without assuming port ownership."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from .devices.identity import DeviceIdentity
from .native_plant import PLANT_REPORTS, PlantEquipment, WaterSample, read_sample
from .protocol.tn4 import ReportObservation, Tn4Address, Tn4Frame, TruncatedPayload
from .protocol.tn4.payloads.water import (
    DHW_STATUS,
    MASTER_PRESENT,
    MASTER_STATUS,
    PLANT_LOOP_STATUS,
    SETUP_SLOTS,
    TANK_STATUS,
    DhwStatus,
    LoopAssignment,
    LoopSetupSlot,
    LoopStatus,
    LoopTopology,
    TankStatus,
)
from .raw import CaptureGap

if TYPE_CHECKING:
    from .raw import CaptureRecord

_BLOCK = 0x2E7
_UPDATE = 0x2DF
_MOVE = 0x3E7
_NODE = 31
_NO_TOPOLOGY = LoopTopology()
_NO_EQUIPMENT = PlantEquipment()
_BLOCK_HEADER = 3
_UPDATE_HEADER = 4
_PREVIOUS_ADDRESS_BYTES = 2
_ANNOUNCED_SLOTS = 8
_SETUP1 = 0x33
_STATUS = {MASTER_STATUS, PLANT_LOOP_STATUS, DHW_STATUS, TANK_STATUS, *PLANT_REPORTS}
_TRACKED = _STATUS | {MASTER_PRESENT, _BLOCK, _MOVE, _UPDATE}
type _Path = tuple[int, Tn4Address]


@dataclass(frozen=True, slots=True)
class WaterSource:
    port: int
    address: Tn4Address
    identity: DeviceIdentity | None = None
    topology: LoopTopology = _NO_TOPOLOGY
    master: WaterSample[LoopStatus] | None = None
    plant: WaterSample[LoopStatus] | None = None
    dhw: WaterSample[DhwStatus] | None = None
    tanks: tuple[WaterSample[TankStatus], ...] = ()
    equipment: PlantEquipment = _NO_EQUIPMENT
    pending_setup: frozenset[int] = frozenset()
    master_present: bool = False

    @property
    def assignment(self) -> LoopAssignment | None:
        if self.pending_setup:
            return None
        return self.topology.assignment_for(self.address.subnet)

    @property
    def has_measurements(self) -> bool:
        return bool(
            self.master
            or self.plant
            or self.dhw
            or self.tanks
            or self.equipment != _NO_EQUIPMENT,
        )

    @property
    def announces_own_subnet(self) -> bool:
        """A topology claim, not proof of a unique device or physical wiring."""
        return (
            self.address.subnet != 0 and self.address.subnet in self.topology.announced
        )

    def with_topology(
        self,
        topology: LoopTopology,
        *,
        pending: frozenset[int] | None = None,
    ) -> WaterSource:
        updated = replace(
            self,
            topology=topology,
            pending_setup=self.pending_setup if pending is None else pending,
        )
        if (
            self.topology != _NO_TOPOLOGY and self.assignment != updated.assignment
        ) or self.pending_setup != updated.pending_setup:
            # Do not relabel a previous loop's temperatures after reassignment.
            return replace(updated, master=None, plant=None, equipment=_NO_EQUIPMENT)
        return updated

    def with_status(self, frame: Tn4Frame) -> WaterSource:
        if frame.message_id in PLANT_REPORTS:
            return replace(self, equipment=self.equipment.observe(frame))
        if frame.message_id in (MASTER_STATUS, PLANT_LOOP_STATUS):
            master = frame.message_id == MASTER_STATUS
            loop = read_sample(frame, LoopStatus)
            return replace(self, master=loop) if master else replace(self, plant=loop)
        if frame.message_id == DHW_STATUS:
            return replace(self, dhw=read_sample(frame, DhwStatus))
        if frame.message_id != TANK_STATUS:
            msg = "not a water status report"
            raise ValueError(msg)
        tank = read_sample(frame, TankStatus)
        tanks = {s.value.tank_id: s for s in self.tanks}
        tanks[tank.value.tank_id] = tank
        return replace(self, tanks=tuple(tanks[k] for k in sorted(tanks)))


class WaterMonitor:
    """Observe one uninterrupted stream. Sources include non-addressable masters."""

    def __init__(self) -> None:
        self._sources: dict[_Path, WaterSource] = {}
        self._identities: dict[_Path, DeviceIdentity] = {}
        self._moves: dict[_Path, _Path] = {}
        self._reidentify: set[_Path] = set()
        self.dropped = 0

    @property
    def sources(self) -> tuple[WaterSource, ...]:
        return tuple(
            sorted(
                self._sources.values(),
                key=lambda s: (s.port, s.address.subnet, s.address.node),
            ),
        )

    def source(self, port: int, address: Tn4Address) -> WaterSource | None:
        return self._sources.get(
            (port, Tn4Address(address.subnet, address.node & _NODE)),
        )

    def has_master_announcement(self, port: int) -> bool:
        return any(
            s.port == port and s.announces_own_subnet for s in self._sources.values()
        )

    def master_subnets(self, port: int) -> tuple[int, ...]:
        return tuple(
            sorted(
                {
                    s.address.subnet
                    for s in self._sources.values()
                    if s.port == port and s.master_present
                },
            ),
        )

    def forget(self, port: int, address: Tn4Address) -> bool:
        """Discard measurements and identity for a single interrupted path."""
        return self._forget((port, Tn4Address(address.subnet, address.node & _NODE)))

    def _forget(self, path: _Path) -> bool:
        self._reidentify.add(path)
        self._moves.pop(path, None)
        self._identities.pop(path, None)
        return self._sources.pop(path, None) is not None

    def _identity(self, path: _Path, frame: Tn4Frame) -> bool:
        if (report := frame.message.identity_block) is None:
            return False
        old = self._identities.get(path)
        identity = DeviceIdentity.from_report(report, old)
        if identity == old:
            return False
        if identity is None:
            self._identities.pop(path, None)
        else:
            self._identities[path] = identity
        discard = path in self._reidentify or (
            old is not None and (identity is None or identity.merge(old) is None)
        )
        if identity is not None:
            self._reidentify.discard(path)
        elif old is not None:
            self._reidentify.add(path)
        if path not in self._sources:
            return False
        if discard:
            del self._sources[path]
        else:
            self._sources[path] = replace(self._sources[path], identity=identity)
        return True

    def _moved(self, path: _Path, data: bytes) -> bool:
        if len(data) < _PREVIOUS_ADDRESS_BYTES:
            return False
        previous = (path[0], Tn4Address(data[0], data[1] & _NODE))
        if previous == path or (
            self._moves.get(path) == previous
            and previous not in self._sources
            and previous not in self._identities
        ):
            return False
        changed = False
        for site in (previous, path):
            changed |= self._forget(site)
        self._moves[path] = previous
        return changed

    @staticmethod
    def _water(source: WaterSource, frame: Tn4Frame) -> WaterSource | None:
        data = frame.message.payload
        if frame.message_id == MASTER_PRESENT:
            if not source.master_present:
                source = replace(source, master_present=True)
            if not data:
                return source
            return source.with_topology(
                replace(source.topology, announced=tuple(data[:_ANNOUNCED_SLOTS])),
            )
        if frame.message_id == _BLOCK and len(data) >= _BLOCK_HEADER:
            block = int.from_bytes(data[:2], "little")
            if block not in SETUP_SLOTS:
                return None
            if frame.message.block_slots is None:
                return None
            slots = LoopSetupSlot.from_block(block, frame.decoded)
            top = source.topology
            if (
                not slots
                and top == _NO_TOPOLOGY
                and not source.has_measurements
                and not source.pending_setup
            ):
                return None
            return source.with_topology(
                replace(top, setup1=slots)
                if block == _SETUP1
                else replace(top, setup2=slots),
                pending=source.pending_setup - {block},
            )
        if frame.message_id in _STATUS and isinstance(
            frame.message.observation,
            ReportObservation,
        ):
            return source.with_status(frame)
        return None

    def observe(self, record: CaptureRecord) -> bool:
        """Return whether visible water sources changed; never combine input paths."""
        if isinstance(record, CaptureGap):
            self.dropped += record.dropped
            lost = {
                p
                for p in self._sources.keys() | self._identities.keys()
                if record.affects(p[0])
            }
            changed = False
            for path in lost:
                changed |= self._forget(path)
            self._moves = {
                path: old
                for path, old in self._moves.items()
                if not record.affects(path[0])
            }
            return changed
        if (
            not isinstance(record, Tn4Frame)
            or not (record.usable_for_state or record.from_cache)
            or record.message_id not in _TRACKED
        ):
            return False
        path = (record.port, Tn4Address(record.subnet, record.node & _NODE))
        data = record.message.payload
        if record.message_id == _MOVE:
            return self._moved(path, data)
        if record.message_id == _UPDATE:
            if (
                len(data) <= _UPDATE_HEADER
                or (block := int.from_bytes(data[2:4], "little")) not in SETUP_SLOTS
                or isinstance(record.message.observation, TruncatedPayload)
            ):
                return False
            target = (record.port, Tn4Address(data[0], data[1] & _NODE))
            if not target[1].node or (source := self._sources.get(target)) is None:
                return False
            if block in source.pending_setup:
                return False
            top = source.topology
            self._sources[target] = source.with_topology(
                replace(top, setup1=None)
                if block == _SETUP1
                else replace(top, setup2=None),
                pending=source.pending_setup | {block},
            )
            return True
        if record.message_id == _BLOCK and data.startswith(b"\0\0"):
            return self._identity(path, record)
        old = self._sources.get(path)
        source = old or WaterSource(*path, identity=self._identities.get(path))
        updated = self._water(source, record)
        if updated is None:
            return False
        self._sources[path] = updated
        return updated != old
