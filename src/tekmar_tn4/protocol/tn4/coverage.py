"""Unknown fields in otherwise recognizable tN4 payloads."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .payloads.catalog import FcMessage
from .payloads.climate import AIR_MASTER, AIR_MEMBER
from .payloads.io import IO_CHANGE, IO_DISCOVERY, IO_REPLY
from .payloads.layouts import LOCAL_SCHEDULE_OVERRIDE, SnowmeltBlock
from .payloads.line import ModeSyncMessage
from .payloads.scenes import SCENE_RESPONSE_FIELDS
from .payloads.schedules import SETUP_BLOCK
from .payloads.service import NETWORK_TEST_MODE
from .payloads.setpoint import SETPOINT_STATUS
from .payloads.snowmelt import (
    SNOW_REPORT,
    SNOW_REQUEST,
    SNOW_SCAN_ROLE,
    SnowmeltMessage,
    SnowmeltReport,
    snowmelt_key_name,
)
from .payloads.thermostat import FAN_STATUS, SLAB_STATUS
from .payloads.water import DHW_STATUS

if TYPE_CHECKING:
    from collections.abc import Mapping

    from .message import Tn4Message

# An absent slot is not an unknown value. Look only for present codes whose
# decoder could not supply the corresponding label.
_NAMED_FIELDS: dict[int, tuple[str, ...]] = {
    SnowmeltMessage.SEQUENCE_TYPE: ("hydronic", "electric"),
    ModeSyncMessage.REPORT: ("previous_mode", "current_mode"),
    FcMessage.MEMBER: ("override_status", "master_state"),
    FcMessage.MASTER: ("state",),
    NETWORK_TEST_MODE: ("test_mode",),
    SLAB_STATUS: ("slab_status",),
    FAN_STATUS: ("optimum_start",),
    AIR_MEMBER: ("optimum_start",),
    AIR_MASTER: ("heat_optimum_start", "cool_optimum_start"),
    SETPOINT_STATUS: ("optimum_start",),
    DHW_STATUS: ("optimum_start",),
}
_NAMED_BLOCK_FIELDS: dict[int, tuple[str, ...]] = {
    0x03: ("mode_setting",),
    0x0E: tuple(SCENE_RESPONSE_FIELDS),
    SETUP_BLOCK: (
        "heating_schedule_id",
        "cooling_schedule_id",
        "schedule_cycling_rate",
    ),
    0x14: ("units",),
    LOCAL_SCHEDULE_OVERRIDE: ("override_state",),
    SnowmeltBlock.APPLICATION_MODE: ("application_mode",),
}


def unmapped_fields(
    message: Tn4Message,
    fields: Mapping[str, str | float | int],
) -> set[str]:
    """Identify the original scalar fields to mark partial, not device faults."""
    mid = message.message_id
    if mid == SNOW_REQUEST and isinstance(count := fields.get("count"), int):
        scan = fields.get("destination_type") == SNOW_SCAN_ROLE and count == 1
        return {
            f"key{i}"
            for i, key in enumerate(message.payload[2 : 2 + count])
            if snowmelt_key_name(key, scan=scan) is None
        }
    if mid == SNOW_REPORT and (report := message.report_as(SnowmeltReport)):
        return {
            f"pair{i}_{name}"
            for i, pair in enumerate(report.pairs)
            for name in pair.unmapped_fields()
        }
    if mid in (IO_DISCOVERY, IO_REPLY, IO_CHANGE):
        return {"type_id"} if "type_id" in fields and "io_type" not in fields else set()
    names = _NAMED_FIELDS.get(mid, ())
    block = fields.get("block_id")
    if isinstance(block, int) and mid in (0x2E7, 0x2DF):
        names = _NAMED_BLOCK_FIELDS.get(block, ())
    missing = {
        name for name in names if name in fields and name + "_name" not in fields
    }
    if (
        block == SETUP_BLOCK
        and "num_daily_events" in fields
        and "daily_event_count" not in fields
    ):
        missing.add("num_daily_events")
    return missing
