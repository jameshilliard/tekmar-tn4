"""Application coverage is distinct from an invalid link or a device fault."""

import unittest

from tekmar_tn4 import SnowmeltPair, SnowmeltSensorFlag
from tekmar_tn4.protocol.tn4 import (
    DecodeQuality,
    Tn4Address,
    Tn4Message,
    assess_observation,
    unmapped_fields,
)
from tekmar_tn4.protocol.tn4.payloads.layouts import block_word_layout


def message(mid: int, body: str) -> Tn4Message:
    return Tn4Message(mid, Tn4Address(1, 2), bytes.fromhex(body))


class CoverageTests(unittest.TestCase):
    def test_multibyte_masks_keep_fragments_distinct_from_absent_words(self) -> None:
        for block in range(256):
            start = 0
            for _, width in block_word_layout(block):
                for offset in range(start, start + width):
                    if width > 1:
                        with self.subTest(block=block, offset=offset):
                            report = message(
                                0x2E7,
                                f"{block:02x}00 {1 << offset:02x} 03",
                            )
                            result = assess_observation(report.observation)
                            assert result and result.quality is DecodeQuality.PARTIAL
                start += width
        for data in ("750000", "7500033c00", "15000c0000", "15000c00003412"):
            assert assess_observation(message(0x2E7, data).observation) is None
        short = assess_observation(message(0x2E7, "7500033c").observation)
        assert short and short.quality is DecodeQuality.INVALID

    def test_unrecognized_fields_and_known_nonnumeric_values(self) -> None:
        for mid, data, missing in (
            (0x2E7, "030001ff", {"mode_setting"}),
            (0x2E7, "0f0001ff", {"heating_schedule_id"}),
            (0x2E7, "14000207", {"units"}),
            (0x2E7, "140002ff01", set()),
            (0x17F, "090199", {"key0"}),
            (0x17F, "0701ff", set()),
            (0x17E, "09019934ab", {"pair0_key", "pair0_value_raw"}),
            (0x17E, "0902190800190400", {"pair0_water_detect_state"}),
            (0x17E, "09011b0201", set()),
            (0x17E, "09011bff04", {"pair0_operating_substate"}),
            (0x17E, "0901210080", {"pair0_sensor_reserved"}),
            (0x17E, "0901210900", set()),
            (0x1F3, "010203ee0300", {"type_id"}),
            (0x38F, "060100", {"test_mode"}),
            (0x387, "0601", set()),
        ):
            with self.subTest(mid=mid, data=data):
                m = message(mid, data)
                assert unmapped_fields(m, m.decoded) == missing

    def test_io_type_not_channel_selects_temperature(self) -> None:
        for mid, prefix in ((0x1F2, ""), (0x1F3, ""), (0x1F5, "06 733200000000")):
            for tail in ("050006", "0a0006", "050040", "050000", "05ffff"):
                f = message(mid, f"010204 {prefix} {tail}").decoded
                assert f["io_value"] == int.from_bytes(
                    bytes.fromhex(tail)[1:],
                    "little",
                )
                assert f.get("io_value_f") == (68.6 if tail == "050006" else None)

    def test_snowmelt_separates_operating_state_flags_and_contacts(self) -> None:
        f = message(
            0x17E,
            "0907 1a0400 1b0201 1e0200 1cffff 2a0000 2b0100 210902",
        ).decoded
        assert f["pair0_heat_sequence_state_name"] == "running"
        assert f["pair1_operating_state_name"] == "off"
        assert f["pair1_operating_substate_name"] == "running"
        assert f["pair2_zone_type_name"] == "hydronic"
        assert f["pair3_warm_weather_shutdown_state_name"] == "off"
        assert "pair4_system_pump_on" not in f
        assert f["pair5_alert_relay_contacts_name"] == "on"
        assert f["pair6_sensor_water_short"] == f["pair6_sensor_drift"] == 1
        assert f["pair6_sensor_water_open"] == f["pair6_sensor_reserved"] == 0
        for index, flag in enumerate(SnowmeltSensorFlag):
            pair = SnowmeltPair(0x21, 1 << index)
            assert pair.sensor_flags == flag
            assert pair.fields()["sensor_flags"] == 1 << index

    def test_air_and_stage_code_tables_are_distinct(self) -> None:
        f = message(0x36F, "00 40 20 0006 09 00c0").decoded
        assert f["output_1_status_name"] == "on"
        assert f["output_2_status_name"] == "disabled"
        assert f["optimum_start_name"] == "start"
        f = message(0x367, "01 c6 00").decoded
        assert f["override_status_name"] == "purge"
        assert f["priority_level_name"] == "maximum"
        assert message(0x25F, "0c00000000").decoded["fan2_name"] == "unavailable"
        assert message(0x26F, "03000000").decoded["slab_status_name"] == "overheated"

    def test_unusable_clock_warns_without_inventing_a_timestamp(self) -> None:
        for data in ("00010c0000", "ff01000000", "0001000000"):
            m = message(0x31F, data)
            result = assess_observation(m.observation)
            assert result and result.quality is DecodeQuality.COMPLETE and result.notice
            assert "local_datetime" not in m.decoded
