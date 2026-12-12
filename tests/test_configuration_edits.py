import unittest
from calendar import Day
from dataclasses import replace
from datetime import time

from tekmar_tn4 import (
    BridgeManagement,
    DeviceIdentity,
    DeviceIdentityMismatchError,
    NativeField,
    NativeWriteStatus,
    RxFlag,
    ScheduleChange,
    ScheduleConfiguration,
    ScheduleEvent,
    ScheduleProfile,
    ScheduleTarget,
    SetpointApplication,
    SetpointSlot,
    SetpointTargetChange,
    SnowmeltApplication,
    SnowmeltBlock,
    SnowmeltTimerSetting,
    TekmarTn4Client,
    ThermostatTarget,
    Tn4BlockQuery,
    Tn4Frame,
    Tn4Path,
    WritableBlock,
    settings_for_report,
    snowmelt_scene_participation,
    target_edit_available,
    target_setup_block,
)

from .native_fixtures import TEST_PATH, block, frame, identity
from .test_management import Script

_F = NativeField
_654 = DeviceIdentity(105801, 1226, None, None)
_553 = DeviceIdentity(105102, 1222, None, None)
_ID = block(0, bytes.fromhex("1f 499d01 ca04"))
_APP = block(0xD0, bytes.fromhex("03 0300"))
_TIME = block(0x75, bytes.fromhex("03 0101"))
_STORM = block(0x78, bytes.fromhex("03 9204"))
_SCENE = block(0x0E, bytes.fromhex("80 deadbeefcafeff00"))
_CAP = ("0101f04b54", "0401f04b54080005bf04")


def _read(report: Tn4Frame) -> tuple[tuple[str, str], tuple[str, str]]:
    # Single node, no selector. The selected peer reports regardless of a link ACK.
    key = "033540000000" + report.message.payload[:2].hex() + "0000"
    return _CAP, (
        "010ff04b54" + key,
        "040ff04b54" + key + " 020ff04b5403000107000000" + report.body.hex(),
    )


class ReportSettingsTests(unittest.TestCase):
    def test_thermostat_setup_read_is_not_permission_to_edit(self) -> None:
        early = DeviceIdentity(102302, 1181, None, None).product
        product, snow = _553.product, _654.product
        assert product and early and snow
        assert target_setup_block(product, ThermostatTarget.HEAT) is None
        assert target_setup_block(product, ThermostatTarget.FLOOR) == 0x0D
        assert target_setup_block(early, ThermostatTarget.FLOOR) == 0x17
        assert target_setup_block(product, ThermostatTarget.FAN) == 0x08
        assert target_setup_block(snow, ThermostatTarget.FAN) is None
        assert not target_edit_available(product, None, ThermostatTarget.FLOOR, {})

    def test_none_away_needs_an_exact_654_operating_application_and_one_flag(
        self,
    ) -> None:
        assert snowmelt_scene_participation(_SCENE, _654, _APP) is False
        for raw in (
            "80 00",
            "80 deadbeefcafeff02",
            "80 deadbeefcafeff0000",
            "81 deadbeefcafeff00",
            "00 deadbeefcafeff00",
        ):
            assert (
                snowmelt_scene_participation(
                    block(0x0E, bytes.fromhex(raw)),
                    _654,
                    _APP,
                )
                is None
            )
        for who, app in (
            (_553, _APP),
            (replace(_654, j_number=None), _APP),
            (_654, None),
            (_654, replace(_APP, port=0)),
            (_654, block(0xD0, bytes.fromhex("01 04"))),
        ):
            assert snowmelt_scene_participation(_SCENE, who, app) is None

    def test_read_supported_wire_fields_without_reversing_display_conversions(
        self,
    ) -> None:
        temps = block(5, bytes.fromhex("11 28eeabcd00"))
        assert temps.decoded["wake_f"] == 68.0
        assert settings_for_report(5, temps, _553) == {_F.WAKE: 40, _F.AWAY: 0}
        # On an early 552 Monday is wire index one; zero is Sunday.
        early = DeviceIdentity(105103, 1213, 13, None)
        days = block(0x10, bytes.fromhex("03 9036aabbccddee"))
        assert settings_for_report(0x10, days, early) == {_F.MONDAY: 54, _F.SUNDAY: 144}
        for z in (None, 255):
            assert not settings_for_report(0x10, days, replace(early, z_number=z))
        indexed = block(0x38, bytes.fromhex("81 5a01020304050690"))
        timer = DeviceIdentity(101103, 1173, None, None)
        assert settings_for_report(0x38, indexed, timer) == {
            _F.MASTER_FLAG: 1,
            _F.SCHEDULE_CYCLING_RATE: 1,
            _F.NUM_DAILY_EVENTS: 1,
            _F.SUNDAY: 144,
        }
        assert not settings_for_report(0x38, block(0x38, b"\x80" + bytes(8)), timer)

    def test_timer_requires_confirmed_product_j_and_complete_in_range_word(
        self,
    ) -> None:
        assert settings_for_report(0x75, _TIME, _654) == {
            _F.ADDITIONAL_MELT_TIME_MINUTES: 257,
        }
        for who in (
            None,
            _553,
            replace(_654, j_number=None),
            replace(_654, j_number=1225),
            DeviceIdentity(108401, 1226, None, None),
        ):
            with self.subTest(who=who):
                assert not settings_for_report(0x75, _TIME, who)
        for raw in (
            "00",
            "01 0200",
            "02 00",
            "03 20",
            "03 000000",
            "07 010000",
            "03 6901",
        ):
            with self.subTest(raw=raw):
                assert not settings_for_report(
                    0x75,
                    block(0x75, bytes.fromhex(raw)),
                    _654,
                )
        for bad in (
            frame(0x2DF, bytes.fromhex("3507 7500 0101")),
            block(0x74, bytes.fromhex("03 0101")),
            block(0x75, bytes.fromhex("03 0101"), Tn4Path(3, 0x35, 0)),
            replace(_TIME, rx_flags=RxFlag.EARLY_START),
            replace(_TIME, rx_flags=RxFlag.LOCAL_ECHO),
            replace(_TIME, port=99),
        ):
            assert not settings_for_report(0x75, bad, _654)
        for b in (0x73, 0x76, 0x7C, 0xC4, 0xA7):
            assert not settings_for_report(b, block(b, b"\x01\x01"), _654)

    def test_schedule_rtc_is_copy_only_in_full_and_legacy_reports(self) -> None:
        for body in ("1d 01ad020100", "1d 01ad02010000", "3d 01ad02010085"):
            values = settings_for_report(0x0F, block(0x0F, bytes.fromhex(body)), _553)
            assert values == {
                _F.HEATING_SCHEDULE_ID: 1,
                _F.SCHEDULE_CYCLING_RATE: 2,
                _F.NUM_DAILY_EVENTS: 1,
                _F.OPTIMUM_START_OPERATION: 0,
            }
        for body in ("3d 0102030405", "1d 01ad02010085", "3f 01ad0201008500"):
            assert not settings_for_report(0x0F, block(0x0F, bytes.fromhex(body)), _553)

    def test_display_units_model_access_and_sibling_rules(self) -> None:
        for product, part, allowed in (
            (103301, 1191, (2, 3)),
            (104103, 1206, (2, 3)),
            (102304, 1182, (2, 3)),
            (107201, 1234, (0, 1, 2, 3, 4)),
            (99202, 1128, (2, 3, 4)),
            (105102, 1222, (2, 3)),
            (105102, 1336, (2, 3)),
            (105801, 1226, (2, 3)),
        ):
            who = DeviceIdentity(product, part, None, None)
            for access in range(6):
                prefs = block(0x14, bytes([3, access, 1, 251, 252, 253, 254]))
                with self.subTest(who=who, access=access):
                    assert settings_for_report(0x14, prefs, who) == (
                        {_F.TEMPERATURE_UNITS: 1} if access in allowed else {}
                    )
        prefs = block(0x14, bytes.fromhex("02 ff00cafeabad"))
        assert settings_for_report(0x14, prefs, _553) == {_F.TEMPERATURE_UNITS: 0}
        for who in (
            replace(_553, j_number=None),
            replace(_553, j_number=1226),
            DeviceIdentity(105103, 1213, None, None),
        ):
            assert not settings_for_report(0x14, prefs, who)
        for raw in (
            "01 0301cafeabad",
            "02 01",
            "02 0302cafeabad",
            "42 0301cafeabad",
            "02 0301cafeabad00",
        ):
            assert not settings_for_report(0x14, block(0x14, bytes.fromhex(raw)), _553)

    def test_stored_timer_is_not_a_sensor_or_an_operating_state(self) -> None:
        table: dict[tuple[int, int | None], Tn4Frame] = {(0xD0, None): _APP}
        for b, raw, bounds in (
            (0x74, "03 1e00", (30, 1440)),
            (0x75, "03 0000", (0, 360)),
            (0x79, "03 a005", (30, 1440)),
        ):
            report = block(b, bytes.fromhex(raw))
            selected = SnowmeltTimerSetting.from_reports(
                SnowmeltBlock(b),
                report,
                _654,
                table | {(0x78, None): _STORM},
            )
            assert selected and selected.bounds_minutes == bounds
            assert selected.dependencies == ((_APP, _STORM) if b == 0x79 else (_APP,))
            for app in (
                None,
                replace(_APP, port=0),
                block(0xD0, bytes.fromhex("02 0300")),
                block(0xD0, b"\x01\x04"),
                block(0xD0, b"\x01\x05"),
                block(0xD0, bytes.fromhex("03 0300ff")),
            ):
                invalid: dict[tuple[int, int | None], Tn4Frame] = (
                    {(0xD0, None): app, (0x78, None): _STORM}
                    if app
                    else {(0x78, None): _STORM}
                )
                assert (
                    SnowmeltTimerSetting.from_reports(
                        SnowmeltBlock(b),
                        report,
                        _654,
                        invalid,
                    )
                    is None
                )
        for raw in (
            "03 0000",
            "03 0040",
            "03 ffff",
            "03 0100",
            "03 aa09",
            "01 9204",
            "03 920400",
        ):
            storm = table | {(0x78, None): block(0x78, bytes.fromhex(raw))}
            assert (
                SnowmeltTimerSetting.from_reports(
                    SnowmeltBlock.STORM_TIME,
                    block(0x79, b"\x03\x1e\0"),
                    _654,
                    storm,
                )
                is None
            )


class GuardedConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def test_none_away_sends_only_reviewed_block_once_and_checks_readback(
        self,
    ) -> None:
        key = "0335070e0000008008deadbeefcafeff00deadbeefcafeff01"
        script = Script(
            *_read(_ID),
            *_read(_APP),
            *_read(_SCENE),
            _CAP,
            ("0011f04b54" + key, "0311f04b54" + key + " 0211f04b5403000000"),
            *_read(block(0x0E, bytes.fromhex("80 01"))),
        )
        async with TekmarTn4Client(script) as client:
            result = await BridgeManagement(client).write_snowmelt_scene_participation(
                3,
                TEST_PATH.address,
                enabled=True,
                expected_identity=_654,
                expected_report=_SCENE,
                expected_application_report=_APP,
                preview=False,
            )
            assert result.status is NativeWriteStatus.CONFIRMED
            assert result.proposed.to_bytes() == bytes.fromhex(
                "6df0000c 3507 0e00 deadbeefcafeff01",
            )
            assert not script.rows
        for denied in (
            Script(*_read(identity(105801))),
            Script(*_read(_ID), *_read(block(0xD0, b"\x01\x02"))),
            Script(
                *_read(_ID),
                *_read(_APP),
                *_read(block(0x0E, bytes.fromhex("80 deadbeefcafefe00"))),
            ),
        ):
            async with TekmarTn4Client(denied) as client:
                with self.assertRaises(ValueError):
                    await BridgeManagement(client).write_snowmelt_scene_participation(
                        3,
                        TEST_PATH.address,
                        enabled=True,
                        expected_identity=_654,
                        expected_report=_SCENE,
                        expected_application_report=_APP,
                        preview=False,
                    )
                assert not denied.rows

    async def test_timer_preview_and_apply_recheck_all_reviewed_reports(
        self,
    ) -> None:
        reviewed = SnowmeltTimerSetting.from_reports(
            SnowmeltBlock.ADDITIONAL_MELT_TIME,
            _TIME,
            _654,
            {(0xD0, None): _APP},
        )
        assert reviewed is not None
        key = "03350775000000030201016801"
        baseline = (*_read(_APP), *_read(_ID), *_read(_TIME))
        script = Script(
            *baseline,
            *baseline,
            _CAP,
            (
                "0011f04b54" + key,
                "0311f04b54" + key + " 0211f04b5403000000",
            ),
            *_read(block(0x75, bytes.fromhex("03 6801"))),
        )
        async with TekmarTn4Client(script) as client:
            manager = BridgeManagement(client)
            preview = await manager.write_snowmelt_timer(reviewed, 360)
            assert preview.status is NativeWriteStatus.PREVIEW
            assert preview.proposed.to_bytes() == bytes.fromhex(
                "6df00006 3507 7500 6801",
            )
            result = await manager.write_snowmelt_timer(reviewed, 360, preview=False)
            assert result.status is NativeWriteStatus.CONFIRMED and not script.rows

    async def test_no_update_after_timer_identity_or_dependency_changes(self) -> None:
        query = Tn4BlockQuery(TEST_PATH.address, 0x75)
        for id_frame in (
            identity(105801),
            identity(108401),
            block(0, bytes.fromhex("1f 499d01 c904")),
        ):
            script = Script(*_read(id_frame))
            async with TekmarTn4Client(script) as client:
                with self.assertRaises(ValueError):
                    await BridgeManagement(client).write_block(
                        3,
                        query,
                        {_F.ADDITIONAL_MELT_TIME_MINUTES: 33},
                        expected_report=_TIME,
                        preview=False,
                    )
                assert not script.rows
        storm = SnowmeltTimerSetting.from_reports(
            SnowmeltBlock.STORM_TIME,
            block(0x79, bytes.fromhex("03 a005")),
            _654,
            {(0xD0, None): _APP, (0x78, None): _STORM},
        )
        assert storm is not None
        for script in (
            Script(*_read(block(0xD0, bytes.fromhex("03 0200")))),
            Script(*_read(_APP), *_read(block(0x78, bytes.fromhex("03 0000")))),
            Script(*_read(_APP), *_read(_STORM), *_read(identity(105801))),
        ):
            async with TekmarTn4Client(script) as client:
                with self.assertRaises(ValueError):
                    await BridgeManagement(client).write_snowmelt_timer(
                        storm,
                        30,
                        preview=False,
                    )
                assert not script.rows
        script = Script(
            *_read(_APP),
            *_read(_STORM),
            *_read(_ID),
            *_read(block(0x79, bytes.fromhex("03 1e00"))),
        )
        async with TekmarTn4Client(script) as client:
            with self.assertRaisesRegex(ValueError, "selected report"):
                await BridgeManagement(client).write_snowmelt_timer(
                    storm,
                    30,
                    preview=False,
                )
            assert not script.rows

    async def test_display_units_guard_includes_unsupported_siblings_and_route(
        self,
    ) -> None:
        who = block(0, bytes.fromhex("1f 8e9a01 c604"))
        assert DeviceIdentity.from_report(who.message.identity_block) == _553
        prefs = block(0x14, bytes.fromhex("02 f001cafeabad"))
        query = Tn4BlockQuery(TEST_PATH.address, WritableBlock.PREFERENCES)
        for expected in (
            replace(prefs, port=1),
            replace(prefs, rx_flags=RxFlag.LOCAL_ECHO),
            block(0x14, bytes.fromhex("02 f001cafeabae")),
            block(0x14, bytes.fromhex("06 f001cafeabad")),
            block(0x14, bytes.fromhex("02 f001cafeabad"), Tn4Path(3, 0x34, 7)),
            replace(prefs, body=bytes([prefs.body[0] ^ 0x40]) + prefs.body[1:]),
        ):
            script = Script(*_read(who), *_read(prefs))
            async with TekmarTn4Client(script) as client:
                with self.assertRaisesRegex(ValueError, "selected report"):
                    await BridgeManagement(client).write_block(
                        3,
                        query,
                        {_F.TEMPERATURE_UNITS: 0},
                        expected_identity=_553,
                        expected_report=expected,
                        preview=False,
                    )
                assert not script.rows
        script = Script(*_read(who), *_read(prefs))
        async with TekmarTn4Client(script) as client:
            preview = await BridgeManagement(client).write_block(
                3,
                query,
                {_F.TEMPERATURE_UNITS: 0},
                expected_identity=_553,
                expected_report=prefs,
            )
            assert preview.proposed.payload == bytes.fromhex("3507 1400 f000cafeabad")
            assert not script.rows
        async with TekmarTn4Client(Script(*_read(_ID))) as client:
            with self.assertRaises(DeviceIdentityMismatchError):
                await BridgeManagement(client).write_block(
                    3,
                    query,
                    {_F.TEMPERATURE_UNITS: 0},
                    expected_identity=_553,
                    expected_report=prefs,
                    preview=False,
                )

    async def test_semantic_stored_targets_compare_the_actual_reviewed_block(
        self,
    ) -> None:
        peer = TEST_PATH.address
        script = Script(*_read(_ID), *_read(_APP), *_read(_STORM))
        async with TekmarTn4Client(script) as client:
            with self.assertRaisesRegex(ValueError, "selected report"):
                await BridgeManagement(client).write_snowmelt_setpoint(
                    3,
                    peer,
                    SnowmeltBlock.STORM_SETPOINT,
                    2,
                    expected_application=SnowmeltApplication.ELECTRIC,
                    expected_identity=_654,
                    expected_report=block(0x78, bytes.fromhex("03 0000")),
                    preview=False,
                )
            assert not script.rows
        primary = block(0x2C, bytes.fromhex("ff 2006 1006 0000 0009"))
        sleep = block(0x2D, bytes.fromhex("0f f005 0006"))
        for expected in (primary, block(0x2D, bytes.fromhex("0f 0005 0006")), sleep):
            script = Script(
                *_read(identity(101102)),
                *_read(block(0x26, b"\x01\x02")),
                *_read(primary),
                *_read(sleep),
            )
            async with TekmarTn4Client(script) as client:
                change = SetpointTargetChange(
                    SetpointApplication.DHW,
                    SetpointSlot.SLEEP,
                    55,
                )
                edit = BridgeManagement(client).write_setpoint_target(
                    3,
                    peer,
                    change,
                    expected_report=expected,
                    preview=expected is sleep,
                )
                if expected is sleep:
                    assert (await edit).status is NativeWriteStatus.PREVIEW
                else:
                    with self.assertRaisesRegex(ValueError, "selected report"):
                        await edit
                assert not script.rows

    async def test_schedule_time_cannot_expand_reviewed_day_scope_or_replace_row(
        self,
    ) -> None:
        target = ScheduleTarget(TEST_PATH.address)
        ident = identity(105102)
        setup = block(0x0F, bytes.fromhex("0d 010301"))
        config = ScheduleConfiguration(
            target,
            ScheduleProfile.from_identification(ident.message.identity_block),
            setup,
            1,
            3,
            1,
        )
        row = block(0x13, bytes.fromhex("7f 0306090c0f1215"))
        change = ScheduleChange(ScheduleEvent.UNOCCUPIED, Day.FRIDAY, time(8))
        for script, error in (
            (
                Script(*_read(ident), *_read(block(0x0F, bytes.fromhex("0d 010001")))),
                "selected configuration",
            ),
            (
                Script(
                    *_read(ident),
                    *_read(setup),
                    *_read(block(0x13, bytes.fromhex("7f 0306090c0f1216"))),
                ),
                "selected report",
            ),
        ):
            async with TekmarTn4Client(script) as client:
                with self.assertRaisesRegex(ValueError, error):
                    await BridgeManagement(client).write_schedule_time(
                        3,
                        target,
                        change,
                        expected_report=row,
                        expected_config=config,
                        preview=False,
                    )
                assert not script.rows
