"""Independent status-directory records, including explicit fault clears."""

from unittest import IsolatedAsyncioTestCase

from tekmar_tn4 import (
    CachedStatus,
    CacheNotice,
    CacheRemoval,
    ProtocolError,
    StatusCache,
    Tn4Path,
)

_DIRECTORY = bytes.fromhex(
    "00 000a 0100 08000000 46000000 03000000 01000000 01 0030 0c00 "
    "02000080 0058 0000 0000 0000 0000 0000 0100 0000",
)
_ROW = bytes.fromhex("01 4201 08000000 41000000 01 02 44 03 d703 0080")


class TestStatusCache(IsolatedAsyncioTestCase):
    async def test_read_walk_uses_only_the_echoed_ram_cursor(self) -> None:
        responses = {
            b"": _DIRECTORY,
            b"\x01\0\0": b"\x01\0\0" + _ROW[1:],
            b"\x01C\x01": b"\x01C\x01",
        }

        async def request(body: bytes) -> bytes:
            return responses[body]

        async def no_update(_body: bytes) -> bytes:
            self.fail("A single walk must not enable reporting")

        cache = StatusCache(request, no_update)
        stats = await cache.stats()
        assert (stats.used, stats.uptime_seconds, stats.completed_probes) == (1, 70, 1)
        assert (stats.capacity, stats.payload_capacity, stats.payload_used) == (
            2560,
            12288,
            12,
        )
        assert stats.arena_capacity == 22528
        assert stats.evictions == 2**31 + 2
        assert stats.families.line == 1
        assert stats.families.io == 0
        rows = [r async for r in cache.rows()]
        assert rows == [cache.decode_delta(_ROW)]
        row = rows[0]
        assert row.capture_gap and row.observed_seconds == 65
        assert row.path == Tn4Path(2, 0x44, 3)
        assert row.message.payload == b"\0\x80"
        responses[b"\x01C\x01"] = responses[b"\x01\0\0"]
        with self.assertRaisesRegex(ProtocolError, "cursor"):
            _ = [r async for r in cache.rows()]

    async def test_empty_directory_can_have_no_free_arena_bytes(self) -> None:
        async def request(_body: bytes) -> bytes:
            return bytes.fromhex(
                "00 000a 0000 08000000 46000000 03000000 01000000 01 "
                "0000 0000 02000080 0058 0000 0000 0000 0000 0000 0000 0000",
            )

        stats = await StatusCache(request, request).stats()
        assert (stats.used, stats.payload_capacity, stats.payload_used) == (0, 0, 0)

    async def test_directory_rejects_impossible_totals(self) -> None:
        for response in (
            _DIRECTORY[:20],
            _DIRECTORY[:22] + bytes(4) + _DIRECTORY[26:],
            _DIRECTORY[:24] + b"\xff\xff" + _DIRECTORY[26:],
            _DIRECTORY[:30] + b"\x00\x20" + _DIRECTORY[32:],
            _DIRECTORY[:-1] + b"\x01",
        ):

            async def request(_body: bytes, data: bytes = response) -> bytes:
                return data

            with self.subTest(response=response), self.assertRaises(ProtocolError):
                await StatusCache(request, request).stats()

    def test_channel_metadata_is_not_an_extension_of_the_peer_report(self) -> None:
        head = _ROW[:11] + b"\x03" + _ROW[12:15]
        wire = bytes.fromhex("01 02 03 01 0100 aa")
        suffix = b"\x06w1\0\0\0\0"
        for mid in (0x1F2, 0x1F3):
            delta = StatusCache.decode_delta(
                head + mid.to_bytes(2, "little") + wire + suffix,
            )
            assert isinstance(delta, CachedStatus)
            assert delta.capture_gap and delta.message.payload == wire
            assert delta.message.message_id == mid
            assert delta.io_report is not None and delta.io_report.count == 6
            assert delta.decoded["label_text"] == "w1"
            assert "label_text" not in delta.message.decoded
        for bad in (
            head + bytes.fromhex("f301") + wire[:5] + suffix,
            head + bytes.fromhex("d703") + wire + suffix,
            head + bytes.fromhex("f501") + wire + suffix,
            _ROW[:11] + b"\x08" + _ROW[12:],
        ):
            with self.subTest(bad=bad), self.assertRaises(ProtocolError):
                StatusCache.decode_delta(bad)

    def test_peer_return_and_capture_gap_are_independent(self) -> None:
        for flags, gap, before_return in (
            (0, False, False),
            (1, True, False),
            (4, False, True),
            (5, True, True),
        ):
            row = StatusCache.decode_delta(_ROW[:11] + bytes([flags]) + _ROW[12:])
            assert isinstance(row, CachedStatus)
            assert row.capture_gap is gap
            assert row.predates_return is before_return
            assert row.message.payload == b"\x00\x80"

    def test_validation_keeps_sentinels_and_rejects_requests(self) -> None:
        head = _ROW[:15]
        valid = StatusCache.decode_delta(head + bytes.fromhex("7e01 09012affff"))
        assert isinstance(valid, CachedStatus)
        assert valid.message.payload.endswith(b"\xff\xff")
        assert StatusCache.decode_delta(b"\x03") is CacheNotice.RESYNC
        assert StatusCache.decode_delta(
            bytes.fromhex("04 fe01 00000000"),
        ) == CacheRemoval(510, 0)
        for bad in ("04", "04 0000 000000", "04 ffff 00000000", "04 0000 00000000 00"):
            with self.assertRaises(ProtocolError):
                StatusCache.decode_delta(bytes.fromhex(bad))
        for record in ("7f01 01012a", "7e01 09022affff", "7e01 08012a0000", "d703 00"):
            with self.subTest(record=record), self.assertRaises(ProtocolError):
                StatusCache.decode_delta(head + bytes.fromhex(record))

    def test_line_and_discovery_reports_are_not_commands(self) -> None:
        head = _ROW[:15]
        for record in (
            "ff03",
            "ff03 000102",
            "0002 02",
            "1f03 013102031d",
            "f501 01020304000000000000010000",
            "0303 010203",
            "ef02 01",
            "ff02 021e00ff",
            "3703 50",
            "7f03 07",
        ):
            with self.subTest(record=record):
                row = StatusCache.decode_delta(head + bytes.fromhex(record))
                assert isinstance(row, CachedStatus)
        for record in (
            "ff03 000102030405060708",
            "0002",
            "0002 01",
            "1f03 0131",
            "f501 01020304",
            "2f03 010203",
            "ff02 021e",
        ):
            with self.subTest(record=record), self.assertRaises(ProtocolError):
                StatusCache.decode_delta(head + bytes.fromhex(record))
