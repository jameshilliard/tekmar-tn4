"""Independent status-directory records, including explicit fault clears."""

from unittest import IsolatedAsyncioTestCase

from tekmar_tn4 import CachedStatus, CacheNotice, ProtocolError, StatusCache, Tn4Path

_DIRECTORY = bytes.fromhex(
    "00 58 01 0800000000000000 46000000 0300000000000000 0100000000000000 01",
)
_ROW = bytes.fromhex("01 42 0800000000000000 41000000 01 02 44 03 d703 0080")


class TestStatusCache(IsolatedAsyncioTestCase):
    async def test_read_walk_uses_only_the_echoed_ram_cursor(self) -> None:
        responses = {
            b"": _DIRECTORY,
            b"\x01\0": b"\x01\0" + _ROW[1:],
            b"\x01C": b"\x01C",
        }

        async def request(body: bytes) -> bytes:
            return responses[body]

        async def no_update(_body: bytes) -> bytes:
            self.fail("A single walk must not enable reporting")

        cache = StatusCache(request, no_update)
        stats = await cache.stats()
        assert (stats.used, stats.uptime_seconds, stats.completed_probes) == (1, 70, 1)
        rows = [r async for r in cache.rows()]
        assert rows == [cache.decode_delta(_ROW)]
        row = rows[0]
        assert row.capture_gap and row.observed_seconds == 65
        assert row.path == Tn4Path(2, 0x44, 3)
        assert row.message.payload == b"\0\x80"
        responses[b"\x01C"] = responses[b"\x01\0"]
        with self.assertRaisesRegex(ProtocolError, "cursor"):
            _ = [r async for r in cache.rows()]

    def test_validation_keeps_sentinels_and_rejects_requests(self) -> None:
        head = _ROW[:18]
        valid = StatusCache.decode_delta(head + bytes.fromhex("7e01 09012affff"))
        assert isinstance(valid, CachedStatus)
        assert valid.message.payload.endswith(b"\xff\xff")
        assert StatusCache.decode_delta(b"\x03") is CacheNotice.RESYNC
        for record in ("7f01 01012a", "7e01 09022affff", "7e01 08012a0000", "d703 00"):
            with self.subTest(record=record), self.assertRaises(ProtocolError):
                StatusCache.decode_delta(head + bytes.fromhex(record))

    def test_line_and_discovery_reports_are_not_commands(self) -> None:
        head = _ROW[:18]
        for record in (
            "ff03",
            "ff03 000102",
            "0002 02",
            "1f03 013102031d",
            "f501 01020304000000000000010000",
            "0303 010203",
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
        ):
            with self.subTest(record=record), self.assertRaises(ProtocolError):
                StatusCache.decode_delta(head + bytes.fromhex(record))
