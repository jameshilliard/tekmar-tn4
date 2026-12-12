import struct
import unittest
from unittest.mock import AsyncMock

from tekmar_tn4 import FrameCounts, ProtocolError, Tn4Path, TrafficCounters


class TrafficTests(unittest.IsolatedAsyncioTestCase):
    def test_combined_attempts_saturate_at_the_counter_width(self) -> None:
        maximum = 2**32 - 1
        self.assertEqual(FrameCounts(0, maximum, 1, 2).tx_attempts, maximum)

    async def test_port_and_stable_device_directory_preserve_u32(self) -> None:
        high = 2**32 - 1
        path = Tn4Path(4, 0x42, 7)
        key = bytes((4, 0x42, 7))
        counts = FrameCounts(high, 2**30, 5, 3)
        body = struct.pack("<4I", high, 2**30, 5, 3)
        read = AsyncMock(
            side_effect=[
                b"\x04" + body + struct.pack("<3I", 7, 0, 8),
                key + b"\x01" + body,
                struct.pack("<HHI", 256, 1, 7),
                bytes(2) + key + body,
                struct.pack("<HHI", 256, 1, 7),
            ],
        )
        counters = TrafficCounters(read)
        port = await counters.port(4)
        self.assertEqual(port.counts, counts)
        self.assertEqual(port.counts.tx_attempts, 2**30 + 8)
        dev = await counters.device(path)
        self.assertIsNotNone(dev)
        self.assertEqual([d async for d in counters.devices()], [dev])
        self.assertEqual(
            [c.args[0] for c in read.await_args_list],
            [b"\x04", key, b"", bytes(2), b""],
        )

    async def test_missing_or_inconsistent_addresses(self) -> None:
        path = Tn4Path(0, 0, 0)
        counters = TrafficCounters(
            AsyncMock(
                side_effect=[
                    bytes(20),
                    bytes(19),
                    bytes(3) + b"\x02" + bytes(16),
                    bytes(56),
                ],
            ),
        )
        self.assertIsNone(await counters.device(path))
        for _ in range(2):
            with self.assertRaises(ProtocolError):
                await counters.device(path)
        with self.assertRaises(ProtocolError):
            await counters.port(0)

    async def test_recycled_indices_do_not_mix_device_generations(self) -> None:
        current = struct.pack("<HHI", 256, 1, 0)
        read = AsyncMock(
            side_effect=[
                struct.pack("<HHI", 256, 2, 0xFFFFFFFF),
                bytes(2) + bytes([2, 1, 5]) + bytes(16),
                bytes([1, 0]),
                current,
                current,
                bytes(2) + bytes([2, 1, 6]) + bytes(16),
                current,
            ],
        )
        devices = TrafficCounters(read).devices()
        self.assertEqual([d.path async for d in devices], [Tn4Path(2, 1, 6)])
