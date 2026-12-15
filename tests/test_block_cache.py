"""Wire oracles for the MCU cache, independent of firmware layout helpers."""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from tekmar_tn4 import (
    BlockCache,
    BlockCacheSnapshot,
    BridgeManagement,
    CachedBlock,
    CacheNotice,
    CacheRemoval,
    NullTransport,
    ProtocolError,
    ReportSubscription,
    SlotChange,
    TekmarTn4Client,
    Tn4Path,
    TrpcCommand,
    TrpcPacket,
    TrpcService,
)
from tekmar_tn4.management import BridgeMethod
from tekmar_tn4.session import DEFAULT_REPORT_BACKLOG

DIRECTORY = bytes.fromhex(
    "00 0002 0100 08000000 03000000 01000000 08 4007 0200 01 01",
)
ROW = bytes.fromhex("01 2a00 08000000 02 aa 0c 1400 02 ff01")
CHANGE = bytes.fromhex(
    "02 01000000 34120000 02 aa 0c 1400 00 02 0000000000000000 0001000000000000",
)


class TestBlockCache(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.responses: dict[bytes, bytes] = {
            b"": DIRECTORY,
            bytes.fromhex("010000"): b"\x01\0\0" + ROW[1:],
            bytes.fromhex("012b00"): bytes.fromhex("012b00"),
            bytes.fromhex("0200"): b"\x02\0" + CHANGE[1:],
        }
        self.updates: list[bytes] = []
        self.cache = BlockCache(self.request, self.update)

    async def request(self, body: bytes) -> bytes:
        return self.responses[body]

    async def update(self, body: bytes) -> bytes:
        self.updates.append(body)
        return body

    async def test_mask_only_rows_can_coexist_with_a_full_arena(self) -> None:
        self.responses[b""] = bytes.fromhex(
            "00 0002 0100 08000000 03000000 01000000 08 0000 0000 01 01",
        )
        stats = await self.cache.stats()
        assert (stats.used, stats.payload_capacity, stats.payload_used) == (1, 0, 0)
        self.responses[b""] = DIRECTORY[:18] + bytes(2) + DIRECTORY[20:]
        with self.assertRaises(ProtocolError):
            await self.cache.stats()

    async def test_snapshot_and_changes_are_passive(self) -> None:
        stats = await self.cache.stats()
        assert (stats.capacity, stats.used, stats.missed_reports) == (512, 1, 3)
        assert (stats.payload_capacity, stats.payload_used, stats.alias_groups) == (
            1856,
            2,
            1,
        )
        assert stats.reporting
        rows = [row async for row in self.cache.rows()]
        assert len(rows) == 1
        assert rows[0].payload == bytes.fromhex("140002ff01")
        assert rows[0].slots.supported() == {1: 1}
        assert rows[0].path == Tn4Path(2, 0xAA, 12)
        assert self.cache.decode_delta(ROW) == rows[0]
        assert self.cache.decode_delta(b"\x03") is CacheNotice.RESYNC
        changes = [c async for c in self.cache.changes()]
        assert len(changes) == 1
        assert changes[0].changes == (SlotChange(1, 0, 1),)
        assert changes[0].category == "setting_candidate"
        for block in (0x15, 0x16, 0x18, 0x1B, 0x1D, 0x43, 0x49, 0x62, 0x99):
            assert replace(changes[0], block_id=block).category == "telemetry"
        assert replace(changes[0], block_id=0xFFFF).category == "other"
        assert changes[0].gateway_ms == 0x1234
        assert changes[0].selector is None
        assert not self.updates
        await self.cache.set_reporting(enabled=True)
        assert self.updates == [b"\x01"]

    async def test_invalid_rows_are_not_imported_as_state(self) -> None:
        for tail in ("44000207", "1400850102", "14002101020304"):
            with self.subTest(tail=tail), self.assertRaises(ProtocolError):
                self.cache.decode_delta(ROW[:10] + bytes.fromhex(tail))
        for bad in (b"", b"\x01", b"\x03\x00", ROW[:9] + b"\xff" + ROW[10:]):
            with self.subTest(bad=bad), self.assertRaises(ProtocolError):
                self.cache.decode_delta(bad)
        self.responses[bytes.fromhex("012b00")] = bytes.fromhex("012b00") + ROW[1:]
        with self.assertRaisesRegex(ProtocolError, "cursor"):
            _ = [r async for r in self.cache.rows()]

    async def test_invalid_stats_and_evidence(self) -> None:
        self.responses[b""] = DIRECTORY[:-1] + b"\x02"
        with self.assertRaises(ProtocolError):
            await self.cache.stats()
        self.responses[b""] = DIRECTORY[:-4] + bytes.fromhex("4107") + DIRECTORY[-2:]
        with self.assertRaises(ProtocolError):
            await self.cache.stats()
        self.responses[b""] = DIRECTORY
        self.responses[b"\x02\x00"] = b"\x02\0" + CHANGE[1:-8] + bytes(8)
        with self.assertRaises(ProtocolError):
            _ = [c async for c in self.cache.changes()]

    async def test_live_generation_wraps_without_losing_a_valid_delta(self) -> None:
        self.responses[b""] = DIRECTORY[:5] + bytes.fromhex("ffffffff") + DIRECTORY[9:]
        queue: asyncio.Queue[
            tuple[TrpcPacket, TrpcCommand | None] | BaseException | None
        ] = asyncio.Queue()
        reports = ReportSubscription(queue, lambda: None)
        async with aclosing(self.cache.follow(reports)) as stream:
            assert (await anext(stream)).generation == 0xFFFFFFFF
            packet = TrpcPacket(
                TrpcService.REPORT,
                BridgeMethod.NORMAL_BLOCK_CACHE,
                extra=ROW[:3] + bytes(4) + ROW[7:],
            )
            queue.put_nowait((packet, None))
            change = await anext(stream)
            assert isinstance(change, CachedBlock) and change.generation == 0

    async def test_concurrent_snapshot_delta_and_resync(self) -> None:
        queue: asyncio.Queue[
            tuple[TrpcPacket, TrpcCommand | None] | BaseException | None
        ] = asyncio.Queue()

        def send(data: bytes) -> None:
            queue.put_nowait(
                (
                    TrpcPacket(
                        TrpcService.REPORT,
                        BridgeMethod.NORMAL_BLOCK_CACHE,
                        extra=data,
                    ),
                    None,
                ),
            )

        async def request(body: bytes) -> bytes:
            if body == bytes.fromhex("010000") and self.responses[body] != body:
                send(ROW[:3] + (9).to_bytes(4, "little") + ROW[7:-1] + b"\0")
                self.responses[b""] = (
                    DIRECTORY[:5] + (9).to_bytes(4, "little") + DIRECTORY[9:]
                )
            return await self.request(body)

        cache = BlockCache(request, self.update)
        reports = ReportSubscription(queue, lambda: None)
        async with aclosing(cache.follow(reports)) as updates:
            snapshot = await anext(updates)
            assert isinstance(snapshot, BlockCacheSnapshot)
            assert snapshot.generation == 9 and snapshot.rows[0].payload[-1] == 0
            send(ROW[:3] + (10).to_bytes(4, "little") + ROW[7:])
            delta = await anext(updates)
            assert isinstance(delta, CachedBlock) and delta.generation == 10
            self.responses[bytes.fromhex("010000")] = bytes.fromhex("010000")
            self.responses[b""] = DIRECTORY[:3] + bytes(2) + self.responses[b""][5:]
            send(b"\x03")
            replacement = await anext(updates)
            assert isinstance(replacement, BlockCacheSnapshot) and not replacement.rows
            assert self.updates == [b"\x01"]

    async def test_missing_final_delta_is_repaired_without_further_reports(
        self,
    ) -> None:
        queue: asyncio.Queue[
            tuple[TrpcPacket, TrpcCommand | None] | BaseException | None
        ] = asyncio.Queue()
        reports = ReportSubscription(queue, lambda: None)
        with patch("tekmar_tn4._directory_watch._IDLE_CHECK_SECONDS", 0.002):
            async with (
                aclosing(self.cache.follow(reports)) as stream,
                asyncio.timeout(2),
            ):
                before = await anext(stream)
                assert isinstance(before, BlockCacheSnapshot) and before.generation == 8
                self.responses[b""] = (
                    DIRECTORY[:3] + bytes(2) + (9).to_bytes(4, "little") + DIRECTORY[9:]
                )
                self.responses[bytes.fromhex("010000")] = bytes.fromhex("010000")
                after = await anext(stream)
                assert isinstance(after, BlockCacheSnapshot) and after.generation == 9
                assert not after.rows and self.updates == [b"\x01"]

    async def test_two_subscribers_track_reused_slots_without_rescanning(self) -> None:
        transport = NullTransport()
        walks = 0

        async def request(query: bytes) -> bytes:
            nonlocal walks
            if query == bytes.fromhex("010000"):
                walks += 1
                if walks == 2:
                    # The second walk is reading the old occupant when it is evicted.
                    publish(bytes.fromhex("04 2a00 09000000"))
                    publish(bytes.fromhex("01 2a00 0a000000 02 aa 0d 1400 02 ff00"))
                    await anext(fence)
                    await anext(fence)
                    self.responses[b""] = (
                        DIRECTORY[:5] + (10).to_bytes(4, "little") + DIRECTORY[9:]
                    )
            return await self.request(query)

        def publish(extra: bytes) -> None:
            transport.queue_packet(
                TrpcPacket(
                    TrpcService.REPORT,
                    BridgeMethod.NORMAL_BLOCK_CACHE,
                    extra=extra,
                ).to_packet(),
            )

        async with TekmarTn4Client(transport) as client, asyncio.timeout(5):
            manager = BridgeManagement(client)
            manager.block_cache = BlockCache(request, self.update)
            async with (
                manager.watch_block_cache() as first,
                manager.watch_block_cache() as second,
                client.session.reports() as fence,
            ):
                original = await anext(first)
                assert isinstance(original, BlockCacheSnapshot)
                assert original.rows[0].path.node == 12
                other = await anext(second)
                assert isinstance(other, BlockCacheSnapshot)
                assert other.generation == 10 and other.rows[0].path.node == 13
                assert await anext(first) == CacheRemoval(42, 9)
                assert await anext(first) == other.rows[0]
                for gen in range(11, 211, 2):
                    publish(b"\x04\x2a\x00" + gen.to_bytes(4, "little"))
                    publish(ROW[:3] + (gen + 1).to_bytes(4, "little") + ROW[7:])
                    for stream in (first, second):
                        assert await anext(stream) == CacheRemoval(42, gen)
                        assert (await anext(stream)).generation == gen + 1
        assert walks == 2

    async def test_large_snapshot_absorbs_more_deltas_than_queue_capacity(self) -> None:
        queue: asyncio.Queue[
            tuple[TrpcPacket, TrpcCommand | None] | BaseException | None
        ] = asyncio.Queue(DEFAULT_REPORT_BACKLOG)
        count = 1024
        gen = 8
        stats = b"\0" + count.to_bytes(2, "little") * 2

        async def request(cursor: bytes) -> bytes:
            nonlocal gen
            if not cursor:
                return stats + gen.to_bytes(4, "little") + DIRECTORY[9:]
            slot = int.from_bytes(cursor[1:], "little")
            if slot == count:
                return cursor
            retired = slot.to_bytes(2, "little")
            generation = gen.to_bytes(4, "little")
            for tag in (4, 1):
                gen += 1
                extra = bytes([tag]) + retired + gen.to_bytes(4, "little")
                if tag == 1:
                    extra += ROW[7:-1] + b"\0"
                packet = TrpcPacket(
                    TrpcService.REPORT,
                    BridgeMethod.NORMAL_BLOCK_CACHE,
                    extra=extra,
                )
                queue.put_nowait((packet, None))
            return cursor + retired + generation + ROW[7:]

        cache = BlockCache(request, self.update)
        reports = ReportSubscription(queue, lambda: None)
        async with aclosing(cache.follow(reports)) as updates, asyncio.timeout(3):
            observed = await anext(updates)
            assert isinstance(observed, BlockCacheSnapshot)
            assert observed.generation == 8 + 2 * count
            assert len(observed.rows) == count
            assert all(row.payload[-1] == 0 for row in observed.rows)

    async def test_watch_replaces_a_snapshot_after_timeout_and_subscriber_overflow(
        self,
    ) -> None:
        failed = False

        async def request(query: bytes) -> bytes:
            nonlocal failed
            if not failed:
                failed = True
                raise TimeoutError
            return await self.request(query)

        transport = NullTransport()
        report = TrpcPacket(
            TrpcService.REPORT,
            BridgeMethod.NORMAL_BLOCK_CACHE,
            extra=ROW,
        )
        async with TekmarTn4Client(transport) as client, asyncio.timeout(5):
            manager = BridgeManagement(client)
            manager.block_cache = BlockCache(request, self.update)
            with patch("tekmar_tn4._directory_watch._RETRY_SECONDS", 0):
                async with (
                    manager.watch_block_cache() as stream,
                    client.session.reports() as fence,
                ):
                    assert isinstance(await anext(stream), BlockCacheSnapshot)
                    for _ in range(DEFAULT_REPORT_BACKLOG + 1):
                        transport.queue_packet(report.to_packet())
                        await anext(fence)
                    assert isinstance(await anext(stream), BlockCacheSnapshot)
                    assert self.updates == [b"\x01"] * 3
