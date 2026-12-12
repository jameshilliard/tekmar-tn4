import asyncio
import unittest

from tekmar_tn4 import (
    CaptureGap,
    ConnectionClosedError,
    FailureReason,
    GatewayTraceGap,
    InvalidCapture,
    NativeInventory,
    NativePortBusyError,
    NativeStatusQuery,
    NativeTransmitError,
    Packet,
    PortError,
    PortErrorReason,
    ProtocolError,
    RejectReason,
    RxFlag,
    SnowmeltBlock,
    Tn4Address,
    Tn4BlockQuery,
    Tn4Frame,
    Tn4Message,
    Tn4Targets,
    TxResult,
    TxStatus,
)
from tekmar_tn4.raw import BaseRawDispatcher, RawDispatcher

_BODY = bytes.fromhex("12300000")


class RawTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.rx: asyncio.Queue[Packet] = asyncio.Queue()
        self.tx: asyncio.Queue[bytes] = asyncio.Queue()
        self.stream = RawDispatcher(self.tx.put, 2)

    def deliver(self, *data: int) -> None:
        self.rx.put_nowait(Packet(1, bytes(data)))

    async def test_queued_reads_expire_without_sending_or_stealing_terminal(
        self,
    ) -> None:
        host = Tn4Address(0, 0)
        query = Tn4BlockQuery(Tn4Address(0x42, 3), 3)
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            previous = asyncio.create_task(self.stream.send(1, _BODY))
            await self.tx.get()
            previous.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await previous
            block, status = await asyncio.gather(
                self.stream.read_block_group(
                    1,
                    query,
                    source=host,
                    timeout=0.03,
                    wait_for_edits=True,
                ),
                self.stream.read_status(
                    1,
                    NativeStatusQuery.gateway_access(),
                    source=host,
                    timeout=0.01,
                    wait_for_edits=True,
                ),
            )
            assert block.tx_result is status.tx_result is None
            assert block.expired_unsent and status.expired_unsent
            assert not block.transmit_pending and not status.transmit_pending
            assert not block.reports and not status.reports and self.tx.empty()
            with self.assertRaises(NativePortBusyError):
                await self.stream.send(1, _BODY)
            self.stream.feed(Packet(1, bytes.fromhex("020100")))
            next_send = asyncio.create_task(self.stream.send(1, _BODY))
            assert (await self.tx.get()).endswith(_BODY)
            self.stream.feed(Packet(1, bytes.fromhex("020100")))
            assert (await next_send).completed_frame and self.tx.empty()

    async def test_base_submissions_and_capture_have_no_extensions(self) -> None:
        base = BaseRawDispatcher(self.tx.put, 1)
        async with asyncio.timeout(2):
            await base.submit(4, _BODY)
            await base.submit_all(_BODY)
            assert await self.tx.get() == bytes.fromhex("0004 00000000 12300000")
            assert await self.tx.get() == bytes.fromhex("003f 00000000 12300000")
            with self.assertRaises(ValueError):
                await base.submit(0x3F, _BODY)
            with self.assertRaises(ValueError):
                await base.submit_all(_BODY[:-1])
            capture = bytes.fromhex("0004 0a000000 12300000")
            base.feed(Packet(1, capture))
            base.feed(Packet(1, capture))
            assert await base.read() == CaptureGap(1)
            frame = await base.read()
            assert isinstance(frame, Tn4Frame) and frame.rx_flags is None
            for extended in (capture + bytes(1), bytes.fromhex("020400")):
                with self.assertRaisesRegex(ProtocolError, "extension"):
                    base.feed(Packet(1, extended))
            base.finish()
            with self.assertRaises(ConnectionClosedError):
                await base.submit(4, _BODY)
            with self.assertRaises(ConnectionClosedError):
                await base.read()

    async def test_timing_faults_are_capture_only_and_no_ack_is_still_evidence(
        self,
    ) -> None:
        host, peer = Tn4Address(0, 0), Tn4Address(0x42, 3)
        query = Tn4BlockQuery(peer, 3)
        body = Tn4Message(0x2E7, peer, bytes.fromhex("030005010003")).to_bytes()
        prefix = bytes.fromhex("0001 00000000")
        inventory = NativeInventory()
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            task = asyncio.create_task(self.stream.read_block(1, query, source=host))
            await self.tx.get()
            self.stream.feed(Packet(1, bytes.fromhex("020100")))
            for flags in (RxFlag.ACK | RxFlag.EARLY_START, RxFlag.LOCAL_ECHO, 0x80):
                self.stream.feed(Packet(1, prefix + body + bytes([flags])))
                frame = await self.stream.read()
                assert isinstance(frame, Tn4Frame) and frame.rx_flags == flags
                assert inventory.observe(frame) is None
                assert not task.done()
            self.stream.feed(Packet(1, prefix + body + bytes(1)))
            assert (await task).rx_flags == 0
            with self.assertRaisesRegex(ProtocolError, "missing RX flags"):
                self.stream.feed(Packet(1, prefix + body))

    async def test_only_an_affected_gateway_gap_interrupts_an_admitted_read(
        self,
    ) -> None:
        query = Tn4BlockQuery(Tn4Address(0x42, 3), 3)
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            task = asyncio.create_task(
                self.stream.read_block_group(1, query, source=Tn4Address(0, 0)),
            )
            await self.tx.get()

            def gap(mask: int) -> None:
                self.stream.feed(Packet(1, bytes([5, mask, 1]) + bytes(3)))

            gap(2)
            assert await self.stream.read() == GatewayTraceGap(1, 2)
            self.stream.feed(Packet(1, bytes.fromhex("020100")))
            gap(4)
            assert await self.stream.read() == GatewayTraceGap(1, 4)
            await asyncio.sleep(0)
            assert not task.done()
            gap(2)
            assert await self.stream.read() == GatewayTraceGap(1, 2)
            batch = await task
            assert batch.capture_lost and not batch.reports
            assert batch.tx_result == TxResult(1, TxStatus.ACK)
            with self.assertRaisesRegex(ProtocolError, "capture loss"):
                batch.require_report()

    async def test_group_accepts_each_selected_node_once_after_tx_result(
        self,
    ) -> None:
        host = Tn4Address(0, 0)
        query = Tn4BlockQuery(Tn4Targets(0x24, 0b101), 0x44, 129)

        def report(port: int, node: int, value: bytes) -> None:
            body = Tn4Message(0x2E7, Tn4Address(0x24, node), b"\x44\0" + value)
            self.deliver(0, port, 0, 0, 0, 0, *body.to_bytes(), 0)

        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            with self.assertRaisesRegex(ValueError, "multiple nodes"):
                await self.stream.read_block(3, query, source=host)
            task = asyncio.create_task(
                self.stream.read_block_group(3, query, source=host),
            )
            assert (
                await self.tx.get()
                == bytes((0, 3)) + bytes(4) + query.request(host).to_bytes()
            )
            # Same address and selector, but earlier bus traffic.
            report(3, 1, b"\x07\x81\x11\0")
            self.deliver(2, 3, TxStatus.FAILED, FailureReason.NO_ACK)
            report(3, 0, b"\x07\x81\x01\0")
            report(3, 2, b"\x07\x81\x01\0")
            report(4, 3, b"\x07\x81\x01\0")
            report(3, 1, b"\x07\x81\x04\0")
            report(3, 33, b"\x07\x81\x05\0")
            report(3, 3, b"\x07\x80\x01\0")
            report(3, 3, b"\0")
            report(3, 35, b"\x07\x81\x06\0")
            batch = await task
            assert batch.tx_result == TxResult(3, TxStatus.FAILED, FailureReason.NO_ACK)
            assert not batch.missing_nodes
            assert [(f.node, f.decoded["pump_hours"]) for f in batch.reports] == [
                (1, 4),
                (35, 6),
            ]
            assert await self.stream.read() == CaptureGap(7)
            assert self.tx.empty()

    async def test_group_deadline_distinguishes_missing_peer_from_missing_tx(
        self,
    ) -> None:
        host = Tn4Address(0, 0)
        query = Tn4BlockQuery(Tn4Targets(8, 3), 0x15)
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            for lost_tx in (False, True):
                task = asyncio.create_task(
                    self.stream.read_block_group(0, query, source=host, timeout=0.025),
                )
                await self.tx.get()
                if not lost_tx:
                    self.deliver(2, 0, TxStatus.ACK)
                msg = Tn4Message(0x2E7, Tn4Address(8, 2), bytes.fromhex("150000"))
                self.deliver(0, 0, 8, 0, 0, 0, *msg.to_bytes(), 0)
                batch = await task
                assert batch.tx_result == (
                    None if lost_tx else TxResult(0, TxStatus.ACK)
                )
                assert batch.missing_nodes == ((1, 2) if lost_tx else (1,))
                if lost_tx:
                    assert not batch.reports
                else:
                    assert batch.reports[0].decoded["support_mask"] == "0x00"
            with self.assertRaisesRegex(ProtocolError, "send already in progress"):
                await self.stream.send(0, query.request(host))
            self.stream.feed(Packet(1, bytes((2, 0, TxStatus.ACK))))
            self.stream.check_drained()

    async def test_block_reports_are_copied_not_consumed_or_taken_from_backlog(
        self,
    ) -> None:
        peer, host = Tn4Address(0x12, 3), Tn4Address(0, 0)
        query = Tn4BlockQuery(peer, SnowmeltBlock.SNOW_ICE_SENSOR_TYPE, 0)
        body = Tn4Message(0x2E7, peer, bytes.fromhex("7a00030003")).to_bytes()
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            self.stream.feed(Packet(1, bytes((0, 1, 0, 0, 0, 0)) + body + bytes(1)))
            first = asyncio.create_task(self.stream.read_block(1, query, source=host))
            assert (
                await self.tx.get()
                == bytes((0, 1)) + bytes(4) + query.request(host).to_bytes()
            )
            with self.assertRaisesRegex(ProtocolError, "native read already"):
                await self.stream.read_block(1, query, source=host)
            other = asyncio.create_task(self.stream.read_block(2, query, source=host))
            await self.tx.get()
            self.deliver(2, 1, 0)
            # No link ACK; an actual matching report still counts.
            self.deliver(2, 2, 2, 1)
            self.deliver(0, 2, 1, 0, 0, 0, *body, 0)
            assert await other == Tn4Frame(2, 1, body)
            assert not first.done()
            self.deliver(0, 1, 2, 0, 0, 0, *body[:-2], 1, 4, 0)  # Different sensor.
            self.deliver(0, 1, 3, 0, 0, 0, *body, 0)
            assert await first == Tn4Frame(1, 3, body)
            assert await self.stream.read() == CaptureGap(2)
            wrong = await self.stream.read()
            assert isinstance(wrong, Tn4Frame) and wrong.decoded["sensor_id"] == 1
            assert await self.stream.read() == Tn4Frame(1, 3, body)

    async def test_block_timeout_and_rejection_leave_no_report_waiter(self) -> None:
        host = Tn4Address(0, 0)
        query = Tn4BlockQuery(Tn4Address(0, 4), SnowmeltBlock.MELT_SETPOINT)
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            task = asyncio.create_task(self.stream.read_block(0, query, source=host))
            await self.tx.get()
            self.deliver(2, 0, 0)
            self.deliver(3, 255, 2)
            await self.stream.read()  # TxResult has already been delivered.
            assert not task.done()  # ACK alone is not a block report.
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            for status, reason in (
                (TxStatus.REJECTED, RejectReason.INVALID_BODY),
                (TxStatus.FAILED, FailureReason.ARBITRATION_LOST),
                (TxStatus.FAILED, FailureReason.BAD_END),
                (TxStatus.FAILED, FailureReason.ECHO_MISMATCH),
                (TxStatus.FAILED, FailureReason.MISSED_TIMING),
                (TxStatus.FAILED, 0xFF),
            ):
                task = asyncio.create_task(
                    self.stream.read_block(0, query, source=host),
                )
                await self.tx.get()
                peer = Tn4Address(0, 4)
                report = Tn4Message(0x2E7, peer, bytes([query.block_id, 0, 1, 5]))
                self.deliver(0, 0, 0, 0, 0, 0, *report.to_bytes(), 0)
                self.deliver(2, 0, status, reason)
                with self.assertRaises(NativeTransmitError) as ctx:
                    await task
                assert ctx.exception.result == TxResult(0, status, reason)
                assert isinstance(await self.stream.read(), Tn4Frame)
            hanging = asyncio.create_task(self.stream.read_block(0, query, source=host))
            await self.tx.get()
            self.deliver(2, 0, 0)
            self.deliver(3, 255, 2)
            await self.stream.read()
        with self.assertRaises(ConnectionClosedError):
            await hanging

    async def test_independent_completions_and_nonterminal_diagnostics(self) -> None:
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            first = asyncio.create_task(self.stream.send(1, _BODY))
            assert await self.tx.get() == bytes((0, 1)) + bytes(4) + _BODY
            other = asyncio.create_task(self.stream.send(2, _BODY))
            assert await self.tx.get() == bytes((0, 2)) + bytes(4) + _BODY
            self.deliver(3, 1, 1)
            self.deliver(2, 2, 2, 3)
            assert await other == TxResult(
                2,
                TxStatus.FAILED,
                FailureReason.ECHO_MISMATCH,
            )
            assert not first.done()
            assert await self.stream.read() == PortError(
                1,
                PortErrorReason.SEND_IN_PROGRESS,
            )
            with self.assertRaisesRegex(ProtocolError, "already in progress"):
                await self.stream.send(1, _BODY)
            self.deliver(2, 1, 0)
            assert await first == TxResult(1, TxStatus.ACK)
            for code, why in ((2, RejectReason.PIN_UNAVAILABLE), (255, 255)):
                pending = asyncio.create_task(self.stream.send(1, _BODY))
                assert await self.tx.get() == bytes((0, 1)) + bytes(4) + _BODY
                self.deliver(2, 1, 1, code)
                assert await pending == TxResult(1, TxStatus.REJECTED, why)
            assert self.tx.empty()

    async def test_cancelled_send_reserves_port_until_actual_result(self) -> None:
        drain = asyncio.Event()

        async def write(data: bytes) -> None:
            self.tx.put_nowait(data)
            await drain.wait()

        for cancel_during_drain in (True, False):
            with self.subTest(cancel_during_drain=cancel_during_drain):
                if not cancel_during_drain:
                    drain.set()
                stream = RawDispatcher(write, 1)
                async with stream.receiving(self.rx.get), asyncio.timeout(2):
                    send = asyncio.create_task(stream.send(0, _BODY))
                    await self.tx.get()
                    send.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await send
                    with self.assertRaisesRegex(ProtocolError, "already in progress"):
                        await stream.send(0, _BODY)
                    self.deliver(2, 0, 0)
                    self.deliver(3, 255, 2)
                    assert await stream.read() == PortError(
                        255,
                        PortErrorReason.INVALID_PORT,
                    )
                    drain.set()
                    retry = asyncio.create_task(stream.send(0, _BODY))
                    await self.tx.get()
                    self.deliver(2, 0, 2, 1)
                    assert await retry == TxResult(
                        0,
                        TxStatus.FAILED,
                        FailureReason.NO_ACK,
                    )
                    assert self.tx.empty()

    async def test_capture_overflow_cannot_block_transmit_results(self) -> None:
        async with self.stream.receiving(self.rx.get), asyncio.timeout(2):
            pending = asyncio.create_task(self.stream.send(4, _BODY))
            await self.tx.get()
            for tick in range(3):
                self.deliver(0, 0, tick, 0, 0, 0, *_BODY, 0)
            self.deliver(4, 0, 4, 0, 0, 0, 2, 3, 0, 0xA0)
            self.deliver(2, 4, 0)
            assert await pending == TxResult(4, TxStatus.ACK)
            assert await self.stream.read() == CaptureGap(2)
            assert await self.stream.read() == Tn4Frame(0, 2, _BODY)
            assert await self.stream.read() == InvalidCapture(0, 4, 2, 3, b"\xa0")

    async def test_disconnect_or_bad_result_wakes_all_waiters(self) -> None:
        async def receive() -> Packet:
            pkt = await self.rx.get()
            if not pkt.data:
                msg = "link disconnected"
                raise ConnectionClosedError(msg)
            return pkt

        for record, error in (
            ((), ConnectionClosedError),
            ((2, 0, 0, 9), ProtocolError),
        ):
            with self.subTest(record=record), self.assertRaises(error):
                stream = RawDispatcher(self.tx.put, 1)
                async with stream.receiving(receive), asyncio.timeout(2):
                    sends = [asyncio.create_task(stream.send(p, _BODY)) for p in (0, 1)]
                    await self.tx.get()
                    await self.tx.get()
                    reader = asyncio.create_task(stream.read())
                    self.deliver(*record)
                    for task in [*sends, reader]:
                        with self.assertRaises(error):
                            await task
