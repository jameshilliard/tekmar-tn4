"""Byte positions, widths and selectors of addressed tN4 blocks."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

SETPOINT_FIELDS = ("wake", "unoccupied", "occupied", "sleep", "away")
LOCAL_SCHEDULE_OVERRIDE = 0x37
MULTI_WEEK = range(0x38, 0x3C)
H_UNAVAILABLE = (0x4000, 0x8000, 0xC000, 0xFFFF)
FILTER_DATA = 0x0A
RELAY_STATUS = 0x1B
RELAY_RUNTIME_BLOCKS = range(0x1C, 0x22)
TERMINAL_RUNTIME_BLOCKS = range(0x99, 0xA3)
ONBOARD_HUMIDITY_SETUP = 0xA8


class MenuAccess(IntEnum):
    SECURE = 0
    LIMITED = 1
    USER = 2
    INSTALLER = 3
    ADVANCED = 4


class LinkCounterBlock(IntEnum):
    BUS_ERRORS = 0x48
    BUS_EVENTS = 0x49
    MESSAGE_COUNTS = 0x62


class RoomLimit(IntEnum):
    MINIMUM_ROOM_HEAT = 0x52
    MAXIMUM_ROOM_HEAT = 0x53
    MINIMUM_ROOM_COOL = 0x54
    MAXIMUM_ROOM_COOL = 0x55


class FloorLimit(IntEnum):
    MINIMUM_FLOOR = 0x56
    MAXIMUM_FLOOR = 0x57


TEMPERATURE_LIMITS = (*RoomLimit, *FloorLimit)


class OperatingPolicyBlock(IntEnum):
    """Addressed weather, heat-pump and humidity settings."""

    WARM_SHUTDOWN = 0x0B
    COLD_SHUTDOWN = 0x0C
    HEAT_PUMP_CYCLES = 0xA6
    COOL_PURGE = 0xA7
    BALANCE_POINT = 0xA9
    BALANCE_POINT_SCHEDULE = 0xAA
    W1_WARM_SHUTDOWN = 0xAB
    W2_LOCKOUT = 0xAC
    COMPRESSOR_DURING_BACKUP = 0xAD
    BASELOAD = 0xAE
    UNOCCUPIED_HUMIDITY = 0xAF
    HUMIDITY_DIFFERENTIAL = 0xB0


class SnowmeltBlock(IntEnum):
    """Addressed native blocks, not zone-status keys or tRPC methods."""

    MELT_SETPOINT = 0x71
    IDLE_SETPOINT = 0x72
    WATER_SENSITIVITY = 0x73
    MELT_RUN_TIME = 0x74
    ADDITIONAL_MELT_TIME = 0x75
    COLD_WEATHER_CUTOFF = 0x76
    WARM_WEATHER_SHUTDOWN = 0x77
    STORM_SETPOINT = 0x78
    STORM_TIME = 0x79
    SNOW_ICE_SENSOR_TYPE = 0x7A
    SLAB_SENSOR_SELECTION = 0x7B
    SLAB_PROTECTION = 0x7C
    MAXIMUM_MELT_TIME = 0x7D
    ZONE_ID = 0xC0
    SENSOR_ID = 0xC1
    MELT_GROUP = 0xC2
    STORM_GROUP = 0xC3
    TRACKED_ZONE = 0xC4
    MELT_START_TYPE = 0xC5
    SLAB_HIGH = 0xC6
    SLAB_LOW = 0xC7
    SUPPLY_HIGH = 0xC8
    SUPPLY_LOW = 0xC9
    RETURN_HIGH = 0xCA
    RETURN_LOW = 0xCB
    HEAT_RELAY_HOURS = 0xCC
    HEAT_RELAY_CYCLES = 0xCD
    WET_LEVEL = 0xCE
    DRY_LEVEL = 0xCF
    APPLICATION_MODE = 0xD0
    BOILER_MINIMUM = 0xD1
    BOILER_MAXIMUM = 0xD2

    @property
    def selector_field(self) -> str | None:
        selector = BLOCK_SELECTORS.get(self)
        return selector.field if selector else None


SNOW_SLAB_TARGETS = (
    SnowmeltBlock.MELT_SETPOINT,
    SnowmeltBlock.IDLE_SETPOINT,
    SnowmeltBlock.STORM_SETPOINT,
)

# (name, width) in logical byte order. Words are little-endian, including
# those starting at an odd offset after a sensor, relay or control ID.
FixedLayout = tuple[tuple[str, int], ...]


def _octets(*names: str) -> FixedLayout:
    return tuple((name, 1) for name in names)


def _setbacks(quantity: str) -> FixedLayout:
    return _octets(*(f"{state}_{quantity}_raw" for state in SETPOINT_FIELDS))


def _loops(buses: range) -> FixedLayout:
    return tuple(
        field
        for n in buses
        for field in _octets(f"bus{n}_subnet", f"bus{n}_heat_source_id")
    )


_SENSOR = (
    ("sensor_configuration", 1),
    ("current_value_raw", 2),
    ("minimum_value_raw", 2),
    ("maximum_value_raw", 2),
)
_PID = (
    ("proportional_coefficient", 2),
    ("integral_coefficient", 2),
    ("derivative_coefficient", 2),
    ("inhibit_time", 1),
)
_EXCHANGE = _octets("mode") + _setbacks("exchange_target")
_RELAYS = ("heat_stage1", "heat_stage2", "cool_stage1", "cool_stage2", "fan1", "fan2")
_TERMINAL_RUNTIMES = (
    "w1_heat",
    "w1_cool",
    "w2_heat",
    "w2_cool",
    "y1_heat",
    "y1_cool",
    "y2_heat",
    "y2_cool",
    "humidification",
    "dehumidification",
)

FIXED_BLOCKS: dict[int, FixedLayout] = {
    0x01: _octets(
        "stage1_terminal_raw",
        "stage1_pump_flags",
        "stage2_terminal_raw",
        "stage2_pump_flags",
        "stage2_heat_source_raw",
    ),
    0x02: _octets(
        "pump_flags",
        "design_outdoor_temp_raw",
        "design_indoor_temp_raw",
        "design_supply_temp_raw",
        "minimum_supply_temp_raw",
        "maximum_supply_temp_raw",
    ),
    0x04: _octets(
        "supported_cooling_stages",
        "minimum_cooling_run_time",
        "minimum_cooling_off_time",
        "cooling_cph",
        "heat_cool_interlock",
        "heat_cool_priority",
    ),
    0x08: _octets(
        "fan_stage_flags",
        "fan_ventilation_flags",
        "minimum_heating_coil_temp_raw",
        "maximum_cooling_coil_temp_raw",
        "fan_delay",
        "fan_purge",
        "heating_purge",
        "cooling_purge",
    ),
    FILTER_DATA: (
        ("filter_replacement_interval", 2),
        ("time_since_filter_replacement", 2),
    ),
    OperatingPolicyBlock.WARM_SHUTDOWN: _octets("shutdown_source")
    + _setbacks("warm_weather_shutdown"),
    OperatingPolicyBlock.COLD_SHUTDOWN: _setbacks("cold_weather_shutdown"),
    0x0E: _octets(
        "away_period",
        "hold_period",
        "permanent_scene_1",
        "permanent_scene_4",
        "permanent_scene_5",
        "temporary_scene_7",
        "temporary_scene_8",
        "scenes_enabled",
    ),
    0x14: _octets(
        "access_level",
        "units",
        "backlight",
        "time_format",
        "dst_mode",
        "exercise_enable",
    ),
    0x15: (
        ("average_room_temp", 2),
        ("minimum_room_temp", 2),
        ("maximum_room_temp", 2),
    ),
    **dict.fromkeys(range(0x16, 0x1B), _SENSOR),
    RELAY_STATUS: _octets(*(f"{relay}_output" for relay in _RELAYS)),
    **{
        block: ((f"{relay}_accumulated_time", 2),)
        for block, relay in zip(RELAY_RUNTIME_BLOCKS, _RELAYS, strict=True)
    },
    0x22: _octets("mix_output_mode", "mix_actuation_rate"),
    0x23: _octets(
        "boiler_cycle_length",
        "boiler_differential_raw",
        "fire_delay",
        "modulation_speed",
        "minimum_modulation_percent",
        "maximum_modulation_percent",
        "stage_delay",
        "turndown_ratio",
    ),
    0x24: _EXCHANGE + _octets("dhw_sensor_usage", "dhw_boiler_count"),
    0x25: _EXCHANGE,
    0x27: _octets(
        "exchange_supply_temp_raw",
        "maximum_supply_temp_raw",
        "cycle_time",
        "differential_raw",
        "minimum_relay_on_time",
        "minimum_relay_off_time",
        "heat_source_type",
        "priority",
    ),
    0x32: (("manual_override_time", 2),),
    0x33: _loops(range(1, 5)),
    0x34: _loops(range(5, 8)),
    0x35: _octets("available_boilers", "enabled_boilers"),
    0x36: _octets(
        "occupied_tank_target_raw",
        "unoccupied_tank_target_raw",
        "away_tank_target_raw",
        "tank_differential_raw",
    ),
    LOCAL_SCHEDULE_OVERRIDE: _octets("override_state"),
    0x3C: _octets(
        "boiler_number",
        "operation_enable",
        "btc_type",
        "boiler_relay_type",
        "pump_post_purge_time",
        "pump_pre_purge_time",
    ),
    0x3D: _octets(
        "boiler_number",
        "thermal_mass",
        "actuator_motor_speed",
        "fire_delay",
        "starting_modulation",
        "delay",
        "minimum_modulation",
        "maximum_modulation",
    ),
    0x3E: _octets("external_signal_operation", "ems_input_signal", "target_offset_raw"),
    0x3F: _octets(
        "boost_time",
        "staging_mode",
        "setpoint_priority",
        "zone_load_shedding",
        "relay_demand_type",
        "cold_alarm_delay",
        "alarm_relay_delay",
    ),
    0x40: _octets(
        "boiler_rotation",
        "btc1_configuration",
        "fixed_last_boiler",
        "fixed_lead_boiler",
        "boiler_sequence",
    ),
    0x41: _octets(
        "available_primary_pumps",
        "enabled_primary_pumps",
        "available_dhw_pumps",
        "enabled_dhw_pumps",
        "primary_pump_rotation_time",
        "primary_pump_purge_time",
    ),
    0x42: _octets(
        "proof_configuration",
        "pump_proof_delay",
        "combustion_proof_delay",
        "damper_stroke_delay",
    ),
    0x43: (("boiler_number", 1), ("boiler_hours", 2)),
    0x44: (("pump_number", 1), ("pump_hours", 2)),
    0x45: (("boiler_number", 1), ("minimum_output", 2), ("maximum_output", 2)),
    0x46: _octets("heating_source_id") + _PID,
    0x47: _octets("cooling_source_id") + _PID,
    LinkCounterBlock.BUS_ERRORS: _octets(
        "port_id",
        "stuffing_errors",
        "crc_failures",
        "missing_crc_delimiter",
        "missing_ack",
        "missing_ack_delimiter",
        "missing_eof",
        "dominant_bit_errors",
    ),
    LinkCounterBlock.BUS_EVENTS: _octets(
        "port_id",
        "local_port_busy",
        "remote_device_busy",
        "arbitration_losses",
        "error_event_count",
    ),
    0x4A: _octets("plant_mode_setting", "stage3_fire_delay", "staging_selection"),
    0x4B: (("energy_usage_raw", 2),),
    0x4C: (("energy_savings_time", 2),),
    0x4D: (("mix_pump_id", 1), ("mix_pump_hours", 2)),
    0x4E: (("outdoor_low", 2),),
    0x4F: (("outdoor_high", 2),),
    0x50: _octets("available_mix_pumps", "enabled_mix_pumps"),
    **{limit: _setbacks(limit.name.lower()) for limit in TEMPERATURE_LIMITS},
    0x58: _octets("floor_cooling_enable"),
    0x5A: (("tank_id", 1), ("tank_pump_hours", 2)),
    0x5B: _octets("available_tank_pumps", "enabled_tank_pumps"),
    LinkCounterBlock.MESSAGE_COUNTS: (
        ("received_message_count", 4),
        ("transmitted_message_count", 4),
    ),
    SnowmeltBlock.MELT_SETPOINT: (("melt_setpoint", 2),),
    SnowmeltBlock.IDLE_SETPOINT: (("idle_setpoint", 2),),
    SnowmeltBlock.WATER_SENSITIVITY: (("water_sensitivity", 1),),
    SnowmeltBlock.MELT_RUN_TIME: (("melt_run_time_minutes", 2),),
    SnowmeltBlock.ADDITIONAL_MELT_TIME: (("additional_melt_time_minutes", 2),),
    SnowmeltBlock.COLD_WEATHER_CUTOFF: (("cold_weather_cutoff_raw", 2),),
    SnowmeltBlock.WARM_WEATHER_SHUTDOWN: (("warm_weather_shutdown_raw", 2),),
    SnowmeltBlock.STORM_SETPOINT: (("storm_setpoint", 2),),
    SnowmeltBlock.STORM_TIME: (("storm_time_minutes", 2),),
    SnowmeltBlock.SNOW_ICE_SENSOR_TYPE: (
        ("sensor_id", 1),
        ("snow_ice_sensor_configuration", 1),
    ),
    SnowmeltBlock.SLAB_SENSOR_SELECTION: (
        ("sensor_id", 1),
        ("slab_sensor_configuration", 1),
    ),
    SnowmeltBlock.SLAB_PROTECTION: (("slab_protection", 1),),
    SnowmeltBlock.MAXIMUM_MELT_TIME: (("maximum_melt_time_hours", 2),),
    0x83: _octets("water_temperature_flags"),
    0x84: _octets("tn2_bus_link"),
    0x85: _octets("backup_heat_source_type"),
    0x86: _octets("heat_pump_loop_operation"),
    0x87: (("cooling_tank_target_raw", 2),),
    0x88: _octets("floor_cooling_dewpoint_mode_raw"),
    0x89: (("minimum_cooling_tank_target_raw", 2),),
    0x8A: _octets("heat_pump2_configuration"),
    0x8B: _octets("heat_pump_source_id", "heat_pump_source_type"),
    0x8C: _octets("heat_pump_source_id", "heat_pump_switchover_mode"),
    **{
        i: (("heat_pump_source_id", 1), (field, 2))
        for i, field in enumerate(
            (
                "return_heat_limit_raw",
                "return_cool_limit_raw",
                "outdoor_heat_limit_raw",
                "outdoor_cool_limit_raw",
                "minimum_compressor_run_time",
                "minimum_compressor_off_time",
            ),
            0x8D,
        )
    },
    0x93: _octets("heat_pump_interstage_delay"),
    0x94: (("heat_pump_differential_raw", 2),),
    0x95: _octets("backup_heat_delay"),
    0x96: _octets("plant_heat_cool_mode"),
    0x97: _octets("available_heat_pumps", "enabled_heat_pumps"),
    0x98: (("heat_pump_number", 1), ("heat_pump_hours", 2)),
    **{
        block: ((f"{output}_hours", 2),)
        for block, output in zip(
            TERMINAL_RUNTIME_BLOCKS,
            _TERMINAL_RUNTIMES,
            strict=True,
        )
    },
    OperatingPolicyBlock.HEAT_PUMP_CYCLES: _octets("heat_pump_cycles"),
    OperatingPolicyBlock.COOL_PURGE: _octets("cool_purge_minutes"),
    ONBOARD_HUMIDITY_SETUP: _octets("onboard_humidity_sensor_enabled"),
    OperatingPolicyBlock.BALANCE_POINT: _setbacks("balance_point"),
    OperatingPolicyBlock.BALANCE_POINT_SCHEDULE: _octets("balance_point_schedule_id"),
    OperatingPolicyBlock.W1_WARM_SHUTDOWN: _octets("w1_warm_weather_shutdown_raw"),
    OperatingPolicyBlock.W2_LOCKOUT: _octets("w2_lockout_target_raw"),
    OperatingPolicyBlock.COMPRESSOR_DURING_BACKUP: _octets("y_during_w2_mode"),
    OperatingPolicyBlock.BASELOAD: _octets("baseload_mode"),
    OperatingPolicyBlock.UNOCCUPIED_HUMIDITY: _octets("unoccupied_humidity_enabled"),
    OperatingPolicyBlock.HUMIDITY_DIFFERENTIAL: _octets("humidity_differential_raw"),
    SnowmeltBlock.ZONE_ID: (("zone_id", 1),),
    SnowmeltBlock.SENSOR_ID: (("sensor_id", 1),),
    SnowmeltBlock.MELT_GROUP: (("melt_group_id", 1),),
    SnowmeltBlock.STORM_GROUP: (("storm_group_id", 1),),
    SnowmeltBlock.TRACKED_ZONE: (("tracked_zone_id", 1),),
    SnowmeltBlock.MELT_START_TYPE: (("sensor_id", 1), ("melt_start_type", 1)),
    SnowmeltBlock.SLAB_HIGH: (("sensor_id", 1), ("slab_high_raw", 2)),
    SnowmeltBlock.SLAB_LOW: (("sensor_id", 1), ("slab_low_raw", 2)),
    SnowmeltBlock.SUPPLY_HIGH: (("sensor_id", 1), ("supply_high_raw", 2)),
    SnowmeltBlock.SUPPLY_LOW: (("sensor_id", 1), ("supply_low_raw", 2)),
    SnowmeltBlock.RETURN_HIGH: (("sensor_id", 1), ("return_high_raw", 2)),
    SnowmeltBlock.RETURN_LOW: (("sensor_id", 1), ("return_low_raw", 2)),
    SnowmeltBlock.HEAT_RELAY_HOURS: (("relay_id", 1), ("heat_relay_hours", 2)),
    SnowmeltBlock.HEAT_RELAY_CYCLES: (("relay_id", 1), ("heat_relay_cycles", 2)),
    SnowmeltBlock.WET_LEVEL: (("sensor_id", 1), ("wet_level_raw", 2)),
    SnowmeltBlock.DRY_LEVEL: (("sensor_id", 1), ("dry_level_raw", 2)),
    SnowmeltBlock.APPLICATION_MODE: (("application_mode", 1), ("application_type", 1)),
    SnowmeltBlock.BOILER_MINIMUM: (("control_id", 1), ("boiler_minimum_raw", 2)),
    SnowmeltBlock.BOILER_MAXIMUM: (("control_id", 1), ("boiler_maximum_raw", 2)),
}


def control_words(block: int) -> tuple[str, ...]:
    if 0x28 <= block <= 0x31:
        return (
            ("wake", "sleep")
            if block & 1
            else ("wake_occupied", "unoccupied_sleep", "away", "maximum")
        )
    return ()


def block_word_layout(block: int, *, update: bool = False) -> FixedLayout:
    """Logical slot widths for both fixed and application-specific words."""
    return fixed_block_layout(block, update=update) or tuple(
        (name, 2) for name in control_words(block)
    )


def fixed_block_layout(block: int, *, update: bool = False) -> FixedLayout | None:
    """Return the fixed fields for a masked report or an unmasked update."""
    if update and block == LinkCounterBlock.MESSAGE_COUNTS:
        # Only reports establish the optional second word on this block.
        return FIXED_BLOCKS[block][:1]
    return FIXED_BLOCKS.get(block)


@dataclass(frozen=True, slots=True)
class BlockSelector:
    """Identify an indexed report and its verified short request form, if known."""

    field: str
    mask: int
    compact_width: int | None = None


# The selector is in the first report byte. Schedule headers share it with flags.
# Only the listed compact polls are verified; all others use a u32 argument.
BLOCK_SELECTORS: Mapping[int, BlockSelector] = MappingProxyType(
    {
        **dict.fromkeys(MULTI_WEEK, BlockSelector("schedule_id", 7)),
        **{
            block: BlockSelector(FIXED_BLOCKS[block][0][0], 0xFF, width)
            for width, blocks in (
                (
                    None,
                    (
                        0x3C,
                        0x3D,
                        *range(0x45, 0x4A),
                        0x4D,
                        0x5A,
                        0x7A,
                        0x7B,
                        *range(0xC5, 0xD0),
                        0xD1,
                        0xD2,
                    ),
                ),
                (1, (*range(0x8B, 0x93), 0x98)),
                (2, (0x43, 0x44)),
            )
            for block in blocks
        },
    },
)
