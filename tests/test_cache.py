"""Replay independent Normal directory bytes, not synthetic trace events."""

from dataclasses import replace
from unittest import TestCase

from tekmar_tn4 import (
    BlockCache,
    BlockCacheSnapshot,
    CachedBlock,
    CachedStatus,
    CacheRemoval,
    StatusCache,
    StatusSnapshot,
    Tn4Cache,
    Tn4Frame,
    Tn4Path,
)

_PATH = Tn4Path(2, 0x44, 3)


def _block(slot: int, payload: str) -> CachedBlock:
    row = BlockCache.decode_delta(
        bytes([1, slot]) + bytes.fromhex("00 08000000 02 44 03 " + payload),
    )
    assert isinstance(row, CachedBlock)
    return row


def _sample(slot: int, payload: str, *, flags: int = 0) -> CachedStatus:
    row = StatusCache.decode_delta(
        bytes([1, slot])
        + bytes.fromhex("00 08000000 41000000")
        + bytes([flags])
        + bytes.fromhex("02 44 03 " + payload),
    )
    assert isinstance(row, CachedStatus)
    return row


_IDENTITY = _block(9, "00003f c1a201 d20405")
_SENSOR = _block(1, "160007 01 fa05")
_RELAY = _block(2, "1b0001 00")
_HEAT = _sample(1, "6f03 01032a 1806 00 0000")
_COOL = _sample(2, "6f03 21012f fa05 00 0000")
_W1 = _sample(9, "f201 44030001 0100 06 773100000000", flags=2)


class TestCache(TestCase):
    def test_identity_change_retires_only_the_previous_assignment(self) -> None:
        other = Tn4Path(1, _PATH.subnet, _PATH.node)
        replacement = _block(5, "00003f 499d01 ca04 02")
        for snapshot in (False, True):
            cache = Tn4Cache()
            cache.apply_blocks(BlockCacheSnapshot(8, (_IDENTITY, _SENSOR)))
            cache.apply_status(_HEAT)
            cache.apply_status(replace(_W1, path=other))
            if snapshot:
                cache.apply_blocks(BlockCacheSnapshot(9, (_RELAY, replacement)))
                assert cache.state.block(_PATH, 0x1B)
            else:
                cache.apply_blocks(replacement)
            assert cache.state.block(_PATH, 0x16) is None
            assert _IDENTITY.slot not in cache.blocks
            assert cache.state.air_channels(_PATH) is None
            assert set(cache.operating) == {_W1.slot}
            assert cache.state.io_for(other)
            cache.apply_status(_COOL)
            assert cache.state.air_channels(_PATH)

    def test_identity_move_preserves_samples_but_withdrawal_retires_them(self) -> None:
        cache = Tn4Cache()
        cache.apply_status(_HEAT)
        cache.apply_blocks(_IDENTITY)
        cache.apply_blocks(BlockCacheSnapshot(9, (replace(_IDENTITY, slot=3),)))
        assert cache.state.air_channels(_PATH)
        cache.apply_blocks(CacheRemoval(3, 10))
        assert not cache.operating
        cache.apply_blocks(_IDENTITY)
        assert cache.state.air_channels(_PATH) is None

    def test_pump_availability_precedes_runtime_on_each_loop(self) -> None:
        other = Tn4Path(1, 0x45, _PATH.node)
        mix = _block(2, "4d0007 00 3400")
        bank = _block(3, "500003 0101")
        tank = _block(4, "5a0007 01 6700")
        rows = (
            mix,
            bank,
            tank,
            _block(5, "5b0003 0202"),
            replace(_block(6, "4d0007 00 5600"), path=other),
            replace(bank, slot=7, path=other),
        )
        for order in (rows, tuple(reversed(rows))):
            cache = Tn4Cache()
            cache.apply_blocks(BlockCacheSnapshot(8, order))
            cache.apply_status(_HEAT)
            for row in rows:
                restored = cache.state.block(row.path, *row.slots.header.key)
                assert restored and restored.message.payload == row.payload
            cache.apply_blocks(CacheRemoval(mix.slot, 9))
            assert cache.state.block(_PATH, 0x4D, 0) is None
            assert cache.state.block(_PATH, 0x5A, 1)
            assert cache.state.block(other, 0x4D, 0)
            cache.apply_blocks(mix)
            assert cache.state.block(_PATH, 0x4D, 0)

    def test_cold_attach_and_deltas_are_equivalent(self) -> None:
        cache = Tn4Cache()
        blocks = BlockCacheSnapshot(8, (_SENSOR, _RELAY, _IDENTITY))
        status = StatusSnapshot(
            8,
            2,
            (
                replace(_HEAT, observed_seconds=1),
                replace(_COOL, observed_seconds=0xFFFFFFFF),
                replace(_W1, observed_seconds=2),
            ),
        )
        cache.apply_status(status)
        cache.apply_blocks(blocks)
        climate = cache.state.climate(_PATH)
        assert climate and climate.air_channels and climate.air_channels.cool
        assert climate.air_channels.heat
        assert climate.room_temperature_f == 71.0
        assert climate.sensors.inputs[0].current_f == 68.0
        assert climate.heat_stage1_active is True
        assert climate.equipment.relay_status
        assert climate.equipment.relay_status.value.heat_stage1 == 0
        assert climate.w1 and climate.w1.label_text == "w1"
        assert cache.state.io_for(_PATH)[0].channels[0].sample == _W1.io_report
        later = Tn4Cache()
        later.apply_blocks(blocks)
        later.apply_status(StatusSnapshot(8, 2, ()))
        for value in reversed(status.rows):
            later.apply_status(value)
        assert later.state.climate(_PATH) == climate
        report = cache.state.block(_PATH, 0)
        assert report and report.from_cache
        assert not report.usable_for_state
        assert not report.same_block_report(Tn4Frame(_PATH.port, 0, report.body))

    def test_withdrawal_suspicion_and_slot_reuse(self) -> None:
        cache = Tn4Cache()
        cache.apply_blocks(BlockCacheSnapshot(8, (_IDENTITY, _SENSOR)))
        cache.apply_status(StatusSnapshot(8, 65, (_HEAT, _W1)))
        cache.apply_status(replace(_W1, capture_gap=True))
        cache.apply_status(replace(_HEAT, predates_return=True))
        climate = cache.state.climate(_PATH)
        assert climate and climate.w1 is None and climate.air is None
        assert climate.room_temperature_f == 68.0
        assert cache.operating[9].capture_gap
        cache.apply_blocks(CacheRemoval(1, 9))
        climate = cache.state.climate(_PATH)
        assert climate and climate.room_temperature_f is None
        cache.apply_status(_HEAT)
        other = Tn4Path(1, 0x44, 3)
        assert cache.apply_status(replace(_HEAT, path=other)) == {_PATH, other}
        assert cache.state.air_channels(_PATH) is None
        assert cache.state.air_channels(other)
        cache.apply_status(StatusSnapshot(11, 66, ()))
        assert cache.state.paths == (_PATH,)
        cache.apply_status(_W1)
        cache.forget(_PATH)
        assert not cache.blocks and not cache.operating and not cache.state.paths

    def test_group_reports_and_historical_schedule_transitions(self) -> None:
        cache = Tn4Cache()
        for i, value in enumerate(
            (
                "0303 000102",
                "0303 010203",
                "9303 010200",
                "9403 0102",
                "f702 040000",
            ),
        ):
            cache.apply_status(_sample(i, value))
        cache.apply_blocks(_block(4, "0f003f 010101010100"))
        assert cache.state.block(_PATH, 0x0F)
        assert len(cache.state.group_reports_for(_PATH)) == 4
        cache.apply_status(CacheRemoval(1, 9))
        assert len(cache.state.group_reports_for(_PATH)) == 3
        assert cache.state.block(_PATH, 0x0F)

    def test_inhibit_changes_when_a_master_on_another_line_is_removed(self) -> None:
        cache = Tn4Cache()
        master = _sample(8, "7703 21 00 012a fa05 012f fa05 00 0000")
        other = Tn4Path(1, 0x44, 3)
        cache.apply_blocks(_IDENTITY)
        cache.apply_status(_HEAT)
        before = cache.state.climate(_PATH)
        assert before and before.active_air_target
        cache.apply_status(replace(master, path=other))
        inhibited = cache.state.climate(_PATH)
        assert inhibited and inhibited.active_air_target is None
        assert cache.forget(other) == {other, _PATH}
        assert cache.state.climate(_PATH) == before

    def test_source_specific_line_plant_and_fault_values(self) -> None:
        cache = Tn4Cache()
        for i, payload in enumerate(
            ("ef02 01", "ff02 021e00", "3703 50", "7f03 07", "d703 0080"),
        ):
            cache.apply_status(_sample(i, payload))
        assert len(cache.state.line_reports_for(_PATH)) == 2
        source = cache.state.water_source(_PATH)
        assert source and source.equipment.boiler_maximum and source.equipment.cycle
        assert cache.state.fault_report(_PATH)
        cache.apply_status(CacheRemoval(4, 9))
        assert cache.state.fault_report(_PATH) is None
        assert cache.state.water_source(_PATH)
