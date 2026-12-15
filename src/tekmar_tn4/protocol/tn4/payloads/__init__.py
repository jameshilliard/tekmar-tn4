"""Native tN4 payloads, independent of the 482's host-side tRPC methods."""

from __future__ import annotations

from types import MappingProxyType
from typing import TYPE_CHECKING, assert_never

from .catalog import (
    FcMessage,
    fc_master,
    fc_member,
    fc_member_request,
    mode_enable,
    mode_report,
    snow_sequence,
)
from .climate import (
    AIR_GROUP_CONFIG,
    AIR_MASTER,
    AIR_MEMBER,
    AirGroupConfiguration,
    AirStatus,
    ThermostatMode,
)
from .codec import Fields, Reader, ShortPayloadError, temp
from .faults import NETWORK_ERROR, NetworkFault
from .io import IO_CHANGE, IO_DISCOVER, IO_DISCOVERY, IO_REPLY, IO_REQUEST, IoReport
from .layouts import (
    BLOCK_SELECTORS as BLOCK_SELECTORS,
)
from .layouts import (
    H_UNAVAILABLE as H_UNAVAILABLE,
)
from .layouts import (
    LOCAL_SCHEDULE_OVERRIDE,
    MULTI_WEEK,
    SETPOINT_FIELDS,
    FixedLayout,
    FloorLimit,
    fixed_block_layout,
)
from .layouts import (
    SNOW_SLAB_TARGETS as SNOW_SLAB_TARGETS,
)
from .layouts import (
    SnowmeltBlock as SnowmeltBlock,
)
from .line import (
    GROUP_UPDATE,
    LINE_MESSAGES,
    NETWORK_INIT_REQUEST,
    ModeSyncMessage,
)
from .observations import (
    BLOCK_REPORT,
    AmbiguousBlock,
    BlockSlots,
    FieldPayload,
    HumidityObservation,
    IdentityBlock,
    OpaquePayload,
    ReportObservation,
    Tn4Observation,
    TruncatedPayload,
    read_block,
)
from .plant import (
    MIXING_PRESENT,
    MIXING_REPORT,
    MIXING_UPDATE,
    PLANT_OUTPUT,
    MixingPresent,
    MixingReport,
    MixingUpdate,
    PlantOutput,
)
from .scenes import SCENE_RESPONSE_FIELDS, SceneResponse
from .schedules import (
    DAY_NAMES,
    SCHEDULE_STATUS,
    SINGLE_WEEK,
    DailyEvents,
    LocalScheduleOverride,
    ScheduleBinding,
    ScheduleCycle,
    ScheduleEvent,
    ScheduleStatus,
)
from .service import (
    CALIBRATION_MODE,
    CYCLE_LENGTH_REQUEST,
    NETWORK_TEST_MODE,
    NETWORK_TEST_TIME,
)
from .setpoint import SETPOINT_STATUS, SetpointStatus
from .snowmelt import (
    SNOW_BROADCAST_DESTINATION,
    SNOW_REPORT,
    SNOW_REQUEST,
    SnowmeltApplication,
    SnowmeltMessage,
    SnowmeltReport,
)
from .thermostat import (
    FAN_STATUS,
    HUMIDITY_STATUS,
    SLAB_STATUS,
    FanDuctStatus,
    SlabStatus,
    humidity_query,
)
from .water import (
    BOILER_MAXIMUM,
    DHW_STATUS,
    GENERAL_DEMAND,
    MASTER_PRESENT,
    MASTER_STATUS,
    PLANT_LOOP_STATUS,
    RELAY_HEARTBEAT,
    STAGE_DEMAND,
    TANK_STATUS,
    WATER_CYCLE,
    BoilerMaximum,
    DhwStatus,
    GeneralDemand,
    HeatSource,
    LoopStatus,
    RelayHeartbeat,
    StageCommand,
    StageDemand,
    StageSelection,
    TankStatus,
    WaterCycle,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from .observations import ReportValue


def _report(
    read: Callable[[Reader], ReportValue],
) -> Callable[[Reader], ReportObservation]:
    return lambda r: ReportObservation(read(r), r.remaining)


def block_request(r: Reader) -> Fields:
    block, destination = r.word(), r.byte()
    mask = r.dword()
    fields: Fields = {
        "block_id": block,
        "target_subnet": destination,
        "target_nodes_mask": f"0x{mask:08x}",
    }
    width = len(r.remaining)
    selector = BLOCK_SELECTORS.get(block)
    if width >= 4:  # 483 argument word, optionally followed by an unknown extension.
        argument = r.dword()
        fields["arguments"] = argument
        if selector is not None:
            fields[selector.field] = argument
    elif selector is not None and selector.compact_width == width:
        fields[selector.field] = r.byte()
        if width == 2:
            fields["request_reserved_raw"] = r.byte()
    elif selector is None and r.remaining == b"\x00":
        fields["request_reserved_raw"] = r.byte()
    return fields


SCHEDULE_SETUP = (
    "heating_schedule_id",
    "cooling_schedule_id",
    "schedule_cycling_rate",
    "num_daily_events",
    "optimum_start_operation",
    "rtc_setback_enable",
)
CONTROL_APPS = ("setpoint", "hot_tub", "dhw", "floor", "pool")
CONTROL_SETUP = (
    "application_mode",
    "mode_configuration",
    "run_mode_configuration",
    "relay_two_sampling",
    "relay_two_start_time",
    "relay_two_duration",
    "setpoint_enable_address",
    "outdoor_temp_enable",
)

_PACKED_OCTETS = {
    "fan_stage_flags": (
        ("fan_operation_type", 0, 3),
        ("fan_heat_stage1", 2, 3),
        ("fan_heat_stage2", 4, 3),
        ("fan_cool_stage1", 6, 3),
    ),
    "fan_ventilation_flags": (
        ("fan_cool_stage2", 0, 3),
        ("ventilation_mode", 2, 3),
        ("fan_ventilation_reserved", 4, 15),
    ),
    "water_temperature_flags": (
        ("boiler_flag", 0, 1),
        ("mix_flag", 1, 1),
        ("tank_flag", 2, 1),
        ("water_temperature_reserved", 3, 31),
    ),
}


def fixed_value(block: int, name: str, value: int) -> Fields:
    if block in SNOW_SLAB_TARGETS or block in (0x15, 0x4E, 0x4F):
        fields = temp(name, value)
        if value == 0 and block in (
            SnowmeltBlock.IDLE_SETPOINT,
            SnowmeltBlock.STORM_SETPOINT,
        ):
            fields[name] = "off"
        return fields
    fields = {name: value}
    if block in FloorLimit and value:
        # Catalog format 9 converts nonzero u8 values via 1170 + 9 * raw in degH.
        fields[name.removesuffix("_raw") + "_f"] = (320 + 9 * value) / 10
    elif name in _PACKED_OCTETS:
        fields.update(bits(value, *_PACKED_OCTETS[name]))
    elif name in ("pump_flags", "stage1_pump_flags", "stage2_pump_flags"):
        pump = name.removesuffix("_flags")
        fields.update(
            bits(value, (pump + "_delay", 0, 127), (pump + "_required", 7, 1)),
        )
    elif (
        block == 0x0E
        and name in SCENE_RESPONSE_FIELDS
        and value in range(len(SceneResponse))
    ):
        fields[name + "_name"] = SceneResponse(value).name.lower()
    elif block in (0x33, 0x34) and name.endswith("_subnet"):
        prefix = name.removesuffix("_subnet")
        fields.update(
            bits(
                value,
                (prefix + "_water_bus", 0, 7),
                (prefix + "_water_control", 3, 31),
            ),
        )
    elif block in (0x33, 0x34) and name.endswith("_heat_source_id"):
        prefix = name.removesuffix("_id")
        source = HeatSource(value)
        return {
            **fields,
            prefix + "_kind": source.kind.value,
            prefix + "_loop": source.loop,
            prefix + "_mode": source.mode,
        }
    elif block == LOCAL_SCHEDULE_OVERRIDE and value in LocalScheduleOverride:
        fields["override_state_name"] = LocalScheduleOverride(value).name.lower()
    elif (
        block == SnowmeltBlock.APPLICATION_MODE
        and name == "application_mode"
        and value < len(SnowmeltApplication)
    ):
        fields["application_mode_name"] = SnowmeltApplication(value).name.lower()
    return fields


def fixed_fields(block: int, layout: FixedLayout, values: dict[int, int]) -> Fields:
    remaining = dict(values)
    fields: Fields = {}
    start = 0
    for name, width in layout:
        slots = range(start, start + width)
        start += width
        if not all(i in values for i in slots):
            continue
        value = int.from_bytes(bytes(remaining.pop(i) for i in slots), "little")
        fields.update(fixed_value(block, name, value))
    # Preserve partial words and future supported slots without assigning units.
    fields.update({f"byte{i + 1}_raw": value for i, value in remaining.items()})
    return fields


def control_words(block: int) -> tuple[str, ...]:
    if 0x28 <= block <= 0x31:
        return (
            ("wake", "sleep")
            if block & 1
            else ("wake_occupied", "unoccupied_sleep", "away", "maximum")
        )
    return ()


def event_time(day: str, value: int) -> Fields:
    fields: Fields = {day + "_raw": value}
    if value < 144:
        fields[day] = f"{value // 6:02d}:{value % 6 * 10:02d}"
    elif value == 144:
        fields[day] = "disabled"
    return fields


def block_fields(block: int, index: int, value: int) -> Fields:
    if block == 0x26:
        return {CONTROL_SETUP[index]: value}
    if block == 13 and index < 5:
        return {
            ("onboard_sensor", "sensor1", "sensor2", "sensor3", "sensor4")[
                index
            ]: value,
        }
    if block == 0xA3 and index < 2:
        return {("humidity_mode_setup", "dehumidity_mode_setup")[index]: value}
    if block in (0xA4, 0xA5) and index < len(SETPOINT_FIELDS):
        return {SETPOINT_FIELDS[index] + "_target_rh_percent": value}
    if block in (5, 6, 7) and index < len(SETPOINT_FIELDS):
        return temp(SETPOINT_FIELDS[index], value, deg_e=True)
    if block == 7 and index == 5:
        return temp("maximum", value, deg_e=True)
    if block == 9 and index < len(SETPOINT_FIELDS):
        return {SETPOINT_FIELDS[index] + "_fan_percent": value}
    if block == 3 and index < 3:
        if index == 0 and (mode := ThermostatMode.decode(value)) is not None:
            return {"mode_setting": value, "mode_setting_name": mode.name.lower()}
        return {("mode_setting", "heating_cph", "air_group_id")[index]: value}
    if block == 15 and index < len(SCHEDULE_SETUP):
        name = SCHEDULE_SETUP[index]
        fields: Fields = {name: value}
        if index in (0, 1) and value in range(len(ScheduleBinding)):
            fields[name + "_name"] = ScheduleBinding(value).name.lower()
        if index == 2 and value in range(len(ScheduleCycle)):
            fields[name + "_name"] = ScheduleCycle(value).name.lower()
        if index == 3 and value in range(len(DailyEvents)):
            fields["daily_event_count"] = len(DailyEvents(value).events)
        return fields
    if block in SINGLE_WEEK and index < len(DAY_NAMES):
        return event_time(DAY_NAMES[index], value)
    if block in MULTI_WEEK:
        if index == 0:
            return {
                "schedule_id": value & 7,
                "master_flag": value >> 3 & 1,
                "schedule_cycling_rate": value >> 4 & 3,
                "num_daily_events": value >> 6,
            }
        return event_time(DAY_NAMES[index - 1], value)
    return {f"byte{index + 1}_raw": value}


def block_metadata(block: int) -> Fields:
    if 0x28 <= block <= 0x31:
        return {"control_application": CONTROL_APPS[(block - 0x28) // 2]}
    if block in SINGLE_WEEK or block in MULTI_WEEK:
        return {"event": ScheduleEvent(block & 3).name.lower()}
    return {}


def _block_fields(slots: BlockSlots) -> Fields:
    block = slots.header.block_id
    fields = slots.fields()
    layout = fixed_block_layout(block)
    values = slots.supported()
    if layout is not None:
        return fields | fixed_fields(block, layout, values)
    for index, value in values.items():
        fields.update(block_fields(block, index, value))
    for i, name in enumerate(control_words(block)):
        lo, hi = 2 * i, 2 * i + 1
        if lo in values and hi in values:
            fields.update(temp(name, values[lo] | values[hi] << 8))
    return fields | block_metadata(block)


def block_update(r: Reader) -> Fields:
    dest, node = r.take(2)
    block = r.word()
    fields: Fields = {
        "target_subnet": dest,
        "target_node": node & 31,
        "target_node_flags": node >> 5,
        "block_id": block,
    }
    # Updates have no support mask. Decode only layouts with known ordering.
    if (layout := fixed_block_layout(block, update=True)) is not None:
        data = r.take(sum(width for _, width in layout))
        return fields | fixed_fields(block, layout, dict(enumerate(data)))
    words = control_words(block)
    if words:
        if block == 0x2E and len(r.remaining) == 6:
            words = words[:3]  # Some floor controls omit the maximum.
        for name in words:
            fields.update(temp(name, r.word()))
        return fields | block_metadata(block)
    # The stock 482's sensor-setup emitter copies five cached bytes but sets
    # native payload length to eight: four destination/block and four values.
    sizes = {
        3: 3,
        5: 5,
        6: 5,
        7: 6,
        9: 5,
        13: 4 if len(r.remaining) == 4 else 5,
        15: 6,
        0x26: 8,
        0xA3: 2,
        0xA4: 5,
        0xA5: 5,
    }
    size = 7 if block in SINGLE_WEEK else 8 if block in MULTI_WEEK else sizes.get(block)
    if size is not None:
        for index in range(size):
            fields.update(block_fields(block, index, r.byte()))
    return fields | block_metadata(block)


def octets(*names: str) -> Callable[[Reader], Fields]:
    def read(r: Reader) -> Fields:
        return dict(zip(names, r.take(len(names)), strict=True))

    return read


def snow_request(r: Reader) -> Fields:
    address, count = r.take(2)
    if address == SNOW_BROADCAST_DESTINATION:
        return {"broadcast": True, "count": count, "keys_hex": r.take(count).hex()}
    return {
        "destination_type": address & 7,
        "destination_id": address >> 3,
        "count": count,
        "keys_hex": r.take(count).hex(),
    }


def bits(value: int, *fields: tuple[str, int, int]) -> Fields:
    return {name: (value >> shift) & mask for name, shift, mask in fields}


def master_present(r: Reader) -> Fields:
    if not r.remaining:
        return {}  # The 482 also accepts the header alone as proof of presence.
    fields: Fields = {"boiler_subnet": r.byte()}
    for n in range(1, min(7, len(r.remaining)) + 1):
        fields[f"mix{n}_subnet"] = r.byte()
    return fields


DECODERS: dict[int, tuple[str, Callable[[Reader], Fields | Tn4Observation]]] = {
    **{mid: (name, _report(read)) for mid, (name, read) in LINE_MESSAGES.items()},
    0x011: ("ZoneSynchQuery", octets()),
    TANK_STATUS: ("TankStatus", _report(TankStatus.read)),
    SNOW_REQUEST: ("SnowmeltZoneStatusRequest", snow_request),
    SnowmeltMessage.SEQUENCE_TYPE: ("SnowSeqType", snow_sequence),
    IO_REPLY: ("IORequestResponse", _report(IoReport.read_value)),
    IO_REQUEST: ("IORequest", octets("subnet_id", "node_id", "channel_id")),
    IO_DISCOVERY: ("IODiscoverReport", _report(IoReport.read_discovery)),
    IO_DISCOVER: ("IODiscoverRequest", octets("subnet_id", "node_id")),
    GROUP_UPDATE: ("SetpointRemoteEnable", octets("group_id", "enable")),
    0x1F7: ("FactorySelfTestProbe", octets()),
    FAN_STATUS: ("FanDuctStatus", _report(FanDuctStatus.read)),
    SLAB_STATUS: ("SlabStatus", _report(SlabStatus.read)),
    CALIBRATION_MODE: ("CalibrationMode", octets("mode")),
    SCHEDULE_STATUS: ("ScheduleStatus", _report(ScheduleStatus.read)),
    ModeSyncMessage.REPORT: ("ModeSyncReport", mode_report),
    ModeSyncMessage.ENABLE: ("ModeSyncEnable", mode_enable),
    0x307: ("WWSDRequest", octets()),
    0x317: ("RealTimeClockRequest", octets()),
    0x322: ("RHQuery", humidity_query),
    HUMIDITY_STATUS: ("RHReport", HumidityObservation.read),
    0x327: ("OutdoorTemperatureRequest", octets()),
    MIXING_PRESENT: ("MixingModulePresent", _report(MixingPresent.read)),
    MIXING_REPORT: ("MixingModuleReport", _report(MixingReport.read)),
    MIXING_UPDATE: ("MixingModuleUpdate", _report(MixingUpdate.read)),
    **{
        kind: (
            kind.name.title().replace("_", ""),
            _report(StageSelection.read),
        )
        for kind in StageCommand
    },
    GENERAL_DEMAND: ("GeneralDemand", _report(GeneralDemand.read)),
    AIR_GROUP_CONFIG: (
        "AirGroupMasterConfig",
        _report(AirGroupConfiguration.read),
    ),
    AIR_MASTER: (
        "AirGroupMasterStatus",
        _report(lambda r: AirStatus.read(r, master=True)),
    ),
    WATER_CYCLE: ("WaterCycleStart", _report(lambda r: WaterCycle(r.byte()))),
    NETWORK_TEST_TIME: ("NetworkTestTime", lambda r: {"additional_time": r.word()}),
    NETWORK_TEST_MODE: (
        "NetworkTestMode",
        lambda r: {"test_mode": r.byte(), "expected_duration": r.word()},
    ),
    FcMessage.MEMBER_REQUEST: ("FCMemberRequest", fc_member_request),
    FcMessage.MEMBER: ("FCMemberStatus", fc_member),
    FcMessage.MASTER: ("FCMasterStatus", fc_master),
    PLANT_LOOP_STATUS: (
        "PlantLoopStatus",
        _report(lambda r: LoopStatus.read(r, master=False)),
    ),
    0x3E7: (
        "TakingAddress",
        lambda r: (
            {"previous_subnet": r.byte()}
            | bits(r.byte(), ("previous_node", 0, 31), ("locked", 5, 1))
        ),
    ),
    0x3EF: ("AddressTaken", octets()),
    MASTER_PRESENT: ("MasterPresent", master_present),
    SNOW_REPORT: ("SnowmeltZoneStatus", _report(SnowmeltReport.read)),
    IO_CHANGE: ("IOChangeReport", _report(IoReport.read_value)),
    SETPOINT_STATUS: ("SetpointStatus", _report(SetpointStatus.read)),
    DHW_STATUS: ("DHWStatus", _report(DhwStatus.read)),
    PLANT_OUTPUT: ("PlantOutputStatus", _report(PlantOutput.read)),
    0x2D7: ("BlockRequest", block_request),
    0x2DF: ("BlockUpdate", block_update),
    BLOCK_REPORT: ("BlockReport", read_block),
    BOILER_MAXIMUM: (
        "MaximumBoilerPercent",
        _report(lambda r: BoilerMaximum(r.byte())),
    ),
    CYCLE_LENGTH_REQUEST: (
        "CycleLengthRequest",
        lambda r: {"air_group_id": r.byte(), "requested_length": r.byte()},
    ),
    STAGE_DEMAND: ("StageHeatDemand", _report(StageDemand.read)),
    AIR_MEMBER: (
        "AirGroupMemberStatus",
        _report(lambda r: AirStatus.read(r, master=False)),
    ),
    RELAY_HEARTBEAT: (
        "RelayStatusHeartbeat",
        _report(lambda r: RelayHeartbeat(r.byte())),
    ),
    MASTER_STATUS: ("MasterStatus", _report(lambda r: LoopStatus.read(r, master=True))),
    NETWORK_ERROR: ("NetworkError", _report(NetworkFault.read)),
    NETWORK_INIT_REQUEST: ("NetworkInitRequest", lambda _: {}),
    0x3F7: ("MasterQuery", lambda _: {}),
}


# Named by the 486 diagnostic header table; it supplies no payload layout.
MESSAGE_NAMES: dict[int, str] = {
    SnowmeltMessage.RELAY_STATUS: "SnowRelayStatus",
    SnowmeltMessage.MASTER_STATUS: "SnowMasterStatus",
    SnowmeltMessage.HEAT_DEMAND: "SnowHeatDemand",
    SnowmeltMessage.CYCLE_START: "SnowCycleStart",
    SnowmeltMessage.MASTER_PRESENT: "SnowMasterPres",
    SnowmeltMessage.PRIORITY: "SnowPriority",
    SnowmeltMessage.SENSOR_STATUS: "SnowSensorStatus",
    SnowmeltMessage.SENSOR_REQUEST: "SnowSensorReq",
    SnowmeltMessage.ZONE_LOG: "SnowZoneLog",
    ModeSyncMessage.REQUEST: "ModeSyncRequest",
    **{mid: name for mid, (name, _) in DECODERS.items()},
}


def decode_observation(message: int, data: bytes) -> Tn4Observation:
    entry = DECODERS.get(message)
    if entry is None:
        return OpaquePayload(data, named=message in MESSAGE_NAMES)
    reader = Reader(data)
    try:
        value = entry[1](reader)
    except ShortPayloadError as exc:
        return TruncatedPayload(exc.offset, exc.required, exc.available)
    if isinstance(value, dict):
        return FieldPayload(MappingProxyType(value), reader.remaining)
    return value


def observation_fields(value: Tn4Observation) -> Fields:
    """Project an observation to independent display fields without parsing again."""
    match value:
        case HumidityObservation() | IdentityBlock() | ReportObservation():
            return value.fields()
        case BlockSlots():
            return _block_fields(value)
        case AmbiguousBlock():
            return value.header.fields() | {
                "block_layout": "ambiguous",
                "extension_hex": value.remainder.hex(),
            }
        case TruncatedPayload():
            return {"truncated": value.reason}
        case OpaquePayload():
            return {"opaque_hex": value.wire.hex()} if value.named else {}
        case FieldPayload():
            fields = dict(value.values)
            if value.extension:
                fields["extension_hex"] = value.extension.hex()
            return fields
    assert_never(value)


def decode_payload(message: int, data: bytes) -> Fields:
    return observation_fields(decode_observation(message, data))


def details(message: int, payload: bytes) -> str:
    if (name := MESSAGE_NAMES.get(message)) is None:
        return ""
    fields = decode_payload(message, payload)
    return " ".join([name, *(f"{key}={v}" for key, v in fields.items())])
