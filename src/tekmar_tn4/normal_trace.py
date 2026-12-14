"""Nonblocking observation of both sides of a live Normal-mode session."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from struct import Struct
from time import monotonic_ns
from typing import TYPE_CHECKING

from ._capture import (
    CaptureBuffer,
    CaptureEvent,
    CaptureGap,
    GatewayTraceGap,
    InvalidCapture,
    StampedRecord,
)
from ._firmware_info import FirmwareTarget
from .exceptions import ConnectionClosedError, ProtocolError
from .protocol.packet import TYPE_NORMAL_TRACE, TYPE_TN4, TYPE_TRPC
from .protocol.tn4.message import RxFlag, Tn4Frame, Tn4Message
from .protocol.trpc import TrpcPacket
from .raw import FailureReason

if TYPE_CHECKING:
    from .management import BridgeManagement
    from .protocol.packet import Packet

_TX_DETAILS = 2
_TRACE_PREFIX_BYTES = 2
_STOCK_PREFIX = Struct("<BBI")


@dataclass(frozen=True, slots=True)
class Stock485Record:
    """Normal UART copy or submission, not an independent link observation."""

    bus_mask: int
    timestamp_ds: int
    message: Tn4Message

    @property
    def ports(self) -> tuple[int, ...]:
        return tuple(
            p
            for p in range(FirmwareTarget.GATEWAY_485.ports)
            if self.bus_mask & (1 << p)
        )

    @classmethod
    def decode(cls, data: bytes) -> Stock485Record | None:
        if len(data) < _STOCK_PREFIX.size:
            return None
        service, mask, ticks = _STOCK_PREFIX.unpack_from(data)
        if service != 0:
            return None
        try:
            return cls(
                mask,
                ticks,
                Tn4Message.from_bytes(data[_STOCK_PREFIX.size :]),
            )
        except ValueError:
            return None


class TraceOrigin(IntEnum):
    SETTING = 0
    BROADCAST = 1
    DISCOVERY = 2
    PROBE = 3
    STAGE_COMMAND = 4
    SERVICE_FRAME = 5
    STOCK_HOST = 6
    SWEEP = 7
    UNKNOWN = 0xFF


@dataclass(frozen=True, slots=True)
class NormalTraceState:
    port_mask: int
    gateway_drops: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class TraceRx:
    frame: Tn4Frame
    flags: RxFlag


@dataclass(frozen=True, slots=True)
class TraceTx:
    frame: Tn4Frame
    origin: TraceOrigin | int
    # None is a link ACK, not confirmation of an application-level change.
    failure: FailureReason | int | None


def _decode_trace(
    data: bytes,
    capture_index: int = 0,
) -> TraceRx | TraceTx | InvalidCapture | GatewayTraceGap | None:
    if data[:1] == bytes((CaptureEvent.GAP,)):
        return GatewayTraceGap.decode(data)
    record = StampedRecord.read(data)
    if record is None:
        return None
    if record.event != CaptureEvent.TX_ATTEMPT:
        sample = record.received(capture_index)
        if isinstance(sample, Tn4Frame):
            return (
                TraceRx(sample, sample.rx_flags)
                if sample.rx_flags is not None
                else None
            )
        return sample
    body = record.body
    try:
        if len(body) >= _TX_DETAILS:
            origin, outcome = body[-_TX_DETAILS:]
            return TraceTx(
                Tn4Frame(record.port, record.timestamp_ms, body[:-_TX_DETAILS]),
                TraceOrigin(origin) if origin in TraceOrigin else origin,
                FailureReason(outcome) if outcome in FailureReason else outcome or None,
            )
    except ValueError:
        return None
    return None


@dataclass(frozen=True, slots=True)
class TracePacket:
    host_monotonic_ns: int
    outbound: bool
    packet: Packet

    @property
    def decoded(
        self,
    ) -> (
        TraceRx
        | TraceTx
        | Stock485Record
        | InvalidCapture
        | GatewayTraceGap
        | TrpcPacket
        | None
    ):
        """Keep malformed and future records accessible via packet.data."""
        if self.packet.type == TYPE_TRPC:
            try:
                return TrpcPacket.from_packet(self.packet)
            except ProtocolError:
                return None
        if self.packet.type == TYPE_TN4:
            return Stock485Record.decode(self.packet.data)
        return (
            _decode_trace(self.packet.data)
            if self.packet.type == TYPE_NORMAL_TRACE
            else None
        )


class NormalTrace(CaptureBuffer[TracePacket]):
    """Single-consumer diagnostic trace of both wire directions."""

    port_mask: int | None = None

    def record(self, packet: Packet, *, outbound: bool) -> None:
        if (
            self.port_mask is not None
            and packet.type == TYPE_NORMAL_TRACE
            and len(packet.data) >= _TRACE_PREFIX_BYTES
            and packet.data[0] in CaptureEvent
        ):
            # Keep unknown records visible. A gap identifies affected ports
            # by mask, whereas the data events name a single physical port.
            event, port = packet.data[:_TRACE_PREFIX_BYTES]
            ports = port if event == CaptureEvent.GAP else 1 << port
            if not self.port_mask & ports:
                return
        self._put(TracePacket(monotonic_ns(), outbound, packet))


class NormalPeerCapture(CaptureBuffer[Tn4Frame | InvalidCapture | GatewayTraceGap]):
    """Peer evidence only, between trace-mask acknowledgements in UART order."""

    def __init__(self, backlog: int, port_mask: int, start: Packet | None) -> None:
        super().__init__(backlog)
        self.port_mask = port_mask
        self._start: Packet | None = start
        self._stop: Packet | None = None
        self._index = 0

    def stop_at(self, reply: Packet) -> None:
        self._stop = reply

    def start_at(self, mask: int, reply: Packet) -> None:
        """Set the capture boundary once the gateway's physical ports are known."""
        self.port_mask = mask
        self._start = reply

    def record(self, packet: Packet, *, outbound: bool) -> None:
        if self.closed or outbound:
            return
        if self._start is not None:
            if packet == self._start:
                self._start = None
            return
        if packet == self._stop:
            self.finish()
            return
        if packet.type != TYPE_NORMAL_TRACE:
            return
        sample = _decode_trace(packet.data, self._index + 1)
        if isinstance(sample, GatewayTraceGap):
            if self.port_mask & sample.port_mask:
                self._put(sample)
        elif isinstance(sample, TraceRx):
            if (
                self.port_mask & (1 << sample.frame.port)
                and sample.frame.usable_for_state
            ):
                self._index = sample.frame.capture_index
                self._put(sample.frame)
        elif isinstance(sample, InvalidCapture):
            if self.port_mask & (1 << sample.port):
                self._put(sample)
        elif not isinstance(sample, TraceTx):
            msg = "unrecognized Normal native trace record"
            self.finish(ProtocolError(msg))

    async def read(self) -> Tn4Frame | InvalidCapture | CaptureGap:
        try:
            return await anext(self)
        except StopAsyncIteration as err:
            msg = "Normal peer capture ended"
            raise ConnectionClosedError(msg) from err


@dataclass(frozen=True, slots=True)
class NormalNativeSession:
    """A single Normal connection providing independent control and peer evidence."""

    management: BridgeManagement
    peers: NormalPeerCapture
