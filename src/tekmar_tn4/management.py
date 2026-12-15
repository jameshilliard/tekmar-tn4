"""Negotiated firmware management over the ordinary vendor tRPC session."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, replace
from enum import IntEnum, IntFlag
from functools import partial
from math import isfinite
from typing import TYPE_CHECKING, Self

from ._bridge_diagnostics import (
    CAPTURE_COUNTERS,
    ERROR_COUNTER,
    ERROR_REPORTING_METHOD,
    LINK_SERVICE_TIMING,
    LINK_TIMING_METHOD,
    PANEL,
    PORT_TRANSMIT_TIMING,
    TRACE_STATE,
    WIRE_VERSION,
    ErrorSource,
)
from ._directory_watch import watch_directory
from ._firmware_info import FirmwareInfo, FirmwareTarget
from ._normal_block import (
    BlockCollector,
    block_edit_terminal,
    block_read_terminal,
    edit_key,
    edit_result,
    tx_outcome,
)
from ._normal_status import status_key, status_read_terminal, status_result
from .alert_inputs import (
    ALERT_INPUT_METHOD,
    ALERT_READING_BYTES,
    AlertInput,
    AlertInputReading,
)
from .block_cache import BlockCache
from .client_presence import protect
from .constants import DEFAULT_BLOCK_TIMEOUT, TN4_PORTS
from .error_reports import ALL_SOURCES, ErrorReports, GatewayErrorCounter, source_mask
from .exceptions import ConnectionClosedError, ProtocolError, TekmarError
from .native_schedule import edit_schedule_time
from .native_schedule_setup import edit_schedule_setup
from .native_setpoint import edit_setpoint_target
from .native_snow_control import apply_snowmelt_group, edit_snowmelt_setpoint
from .native_snow_settings import edit_snowmelt_scene_participation, edit_snowmelt_timer
from .native_status import StatusCollector, snowmelt_status_query
from .native_target_edit import edit_thermostat_target
from .native_write import NativeBlockEditor
from .normal_trace import (
    NormalNativeSession,
    NormalPeerCapture,
    NormalTrace,
    NormalTraceState,
)
from .presence import DeviceDirectory
from .protocol.bridge import (
    ADD_SUBSCRIPTION,
    CLIENT_PRESENCE_METHOD,
    ENTER_UPDATE_METHOD,
    MODE_METHOD,
    NORMAL_BLOCK_CACHE_METHOD,
    NORMAL_PRESENCE_METHOD,
    NORMAL_STATUS_CACHE_METHOD,
    NORMAL_TRACE_METHOD,
    UPDATE_SESSION_METHOD,
    Subscriptions,
    decode_port_mask,
)
from .protocol.tn4.message import Tn4Address, Tn4Targets
from .protocol.tn4.payloads.codec import require_type
from .protocol.tn4.payloads.line import (
    CLOCK_REPORT,
    GROUP_UPDATE,
    NETWORK_INIT_REQUEST,
    ZONE_ADJUSTMENT,
)
from .protocol.tn4.payloads.scenes import SCENE_REPORT
from .protocol.tn4.payloads.service import service_frame_supported
from .protocol.tn4.payloads.water import StageCommand
from .protocol.tn4.payloads.writes import BlockPatch
from .protocol.trpc import (
    ResponseMatch,
    TrpcCommand,
    TrpcMethod,
    TrpcPacket,
    TrpcService,
)
from .raw import NativePortBusyError
from .status_cache import StatusCache
from .traffic import TrafficCounters, traffic_reply_sizes

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
    from struct import Struct

    from ._bridge_diagnostics import ErrorReason
    from ._slot_directory import CacheRemoval
    from .block_cache import BlockCacheSnapshot, CachedBlock
    from .client import TekmarTn4Client
    from .devices.identity import DeviceIdentity
    from .devices.state import Tn4Path
    from .native_schedule import ScheduleChange, ScheduleConfiguration, ScheduleTarget
    from .native_schedule_setup import ScheduleSetupChange, ScheduleSetupResult
    from .native_setpoint import SetpointTargetChange
    from .native_snow_control import SnowmeltGroupResult, SnowmeltOperation
    from .native_snow_settings import SnowmeltTimerSetting
    from .native_status import NativeStatusBatch
    from .native_target_edit import ThermostatTargetChange
    from .native_write import BlockDelivery, NativeWriteResult
    from .presence import PresenceEvent, PresenceSnapshot
    from .protocol.packet import Packet
    from .protocol.tn4.message import Tn4BlockQuery, Tn4Frame, Tn4Message
    from .protocol.tn4.payloads.climate import ThermostatMode
    from .protocol.tn4.payloads.layouts import SnowmeltBlock
    from .protocol.tn4.payloads.schedules import ScheduleBinding
    from .protocol.tn4.payloads.snowmelt import SnowmeltApplication
    from .protocol.tn4.payloads.water import StageSelection
    from .protocol.tn4.payloads.writes import NativeField
    from .protocol.tn4.queries import NativeStatusQuery
    from .raw import NativeBlockBatch, TxResult
    from .session import ReportSubscription
    from .status_cache import CachedStatus, StatusSnapshot

_HANDOFF_VERSION = 7  # Same build record and ISP handoff; no application traffic.
_CAPABILITY_BYTES = 4
_LINK_RESULT_BYTES = 2  # physical port and link outcome
_PORT_RECHECK_SECONDS = 1.0
_BUSY = b"\x01"
_GATEWAY_SOURCE = Tn4Address(0, 0)


def decode_firmware_info(data: bytes) -> FirmwareInfo:
    try:
        return FirmwareInfo.decode(data)
    except ValueError as err:
        raise ProtocolError(str(err)) from err


def _check_source(source: Tn4Address) -> None:
    if source != _GATEWAY_SOURCE:
        msg = "Normal reads use the gateway source address (0, 0)"
        raise ValueError(msg)


def unpack_diagnostic(layout: Struct, data: bytes) -> tuple[int, ...]:
    if len(data) != layout.size:
        msg = (
            f"invalid diagnostic length: expected {layout.size} bytes, got {len(data)}"
        )
        raise ProtocolError(msg)
    return layout.unpack(data)


@dataclass(frozen=True, slots=True)
class PanelState:
    boot_inputs: int
    inputs: int
    test_presses: int
    dip_changes: int
    led_mask: int
    pin_mask: int
    testing: bool

    @classmethod
    def decode(cls, data: bytes) -> Self:
        boot, inputs, presses, changes, leds, pins, testing = unpack_diagnostic(
            PANEL,
            data,
        )
        return cls(boot, inputs, presses, changes, leds, pins, bool(testing))


def check_capture_window(duration: float) -> None:
    if not 0 < duration < 2**32 / 1_000_000:
        msg = "invalid capture window"
        raise ValueError(msg)


async def sample_capture_counters(
    read: Callable[[], Awaitable[bytes]],
    ports: range,
    duration: float,
) -> tuple[int, ...]:
    before = unpack_diagnostic(CAPTURE_COUNTERS, await read())
    await asyncio.sleep(duration)
    after = unpack_diagnostic(CAPTURE_COUNTERS, await read())
    seen = sum(1 << i for i in ports if before[2 + i] != after[2 + i])
    tick_mask = 0xFFFFFFFF
    return (
        (after[0] - before[0]) & tick_mask,
        (after[1] - before[1]) & tick_mask,
        seen,
        *after[7 : 7 + len(ports)],
    )


class BridgeMode(IntEnum):
    NORMAL = 0
    RAW = 1


class BridgeFeature(IntFlag):
    RAW = 1
    ROM_UPDATE = 2
    NORMAL_TRACE = 4
    ERROR_REPORTING = 8
    NORMAL_IDENTITY = 16
    TRAFFIC_COUNTS = 32
    NORMAL_STATUS_READ = 128
    NORMAL_ANNOUNCE = 512
    BLOCK_TRANSFERS = 1024
    ORDERED_TRACE_GAPS = 2048
    NORMAL_DISCOVER = 4096
    ORDERED_NATIVE_RESULTS = 8192
    LINK_TIMING = 16384
    NORMAL_STAGE_COMMAND = 32768
    NORMAL_SERVICE_FRAME = 65536
    NORMAL_BLOCK_CACHE = 1 << 17
    NORMAL_PRESENCE = 1 << 18
    NORMAL_STATUS_CACHE = 1 << 19
    CLIENT_PRESENCE = 1 << 20
    UPDATE_SESSION = 1 << 21
    ADDITIVE_SUBSCRIPTIONS = 1 << 22
    NORMAL_SUBSCRIPTIONS = 1 << 23
    NORMAL_OPERATIONS = 1 << 24


class BridgeMethod(IntEnum):
    CAPABILITIES = 0x544BF001
    MODE = MODE_METHOD
    STATS = 0x544BF003
    BUILD = 0x544BF004
    ENTER_UPDATE = ENTER_UPDATE_METHOD
    ERROR = 0x544BF006
    PANEL = 0x544BF007
    LED_TEST = 0x544BF008
    ACK_MASK = 0x544BF009
    COUNTERS = 0x544BF00A
    NORMAL_TRACE = NORMAL_TRACE_METHOD
    ERROR_REPORTING = ERROR_REPORTING_METHOD
    NORMAL_IDENTITY = 0x544BF00D
    TRAFFIC_COUNTS = 0x544BF00E
    NORMAL_BLOCK_READ = 0x544BF00F
    NORMAL_STATUS_READ = 0x544BF010
    NORMAL_BLOCK_EDIT = 0x544BF011
    NORMAL_ANNOUNCE = 0x544BF012
    NORMAL_DISCOVER = 0x544BF013
    LINK_TIMING = LINK_TIMING_METHOD
    NORMAL_STAGE_COMMAND = 0x544BF015
    NORMAL_SERVICE_FRAME = 0x544BF016
    NORMAL_BLOCK_CACHE = NORMAL_BLOCK_CACHE_METHOD
    NORMAL_PRESENCE = NORMAL_PRESENCE_METHOD
    NORMAL_STATUS_CACHE = NORMAL_STATUS_CACHE_METHOD
    CLIENT_PRESENCE = CLIENT_PRESENCE_METHOD
    NORMAL_SUBSCRIPTIONS = 0x544BF01C
    NORMAL_OPERATIONS = 0x544BF01D
    UPDATE_SESSION = UPDATE_SESSION_METHOD

    @property
    def echoes_port_key(self) -> bool:
        """Port operations echo the entire request key on acceptance and rejection."""
        return self is BridgeMethod.NORMAL_IDENTITY or self in _PORT_OPERATIONS


_PORT_OPERATIONS = frozenset(
    {
        BridgeMethod.NORMAL_BLOCK_READ,
        BridgeMethod.NORMAL_STATUS_READ,
        BridgeMethod.NORMAL_BLOCK_EDIT,
        BridgeMethod.NORMAL_ANNOUNCE,
        BridgeMethod.NORMAL_DISCOVER,
        BridgeMethod.NORMAL_STAGE_COMMAND,
        BridgeMethod.NORMAL_SERVICE_FRAME,
    },
)


def _port_events(port: int, packet: TrpcPacket) -> bool:
    if packet.method_id == BridgeMethod.ERROR:
        return packet.extra[4:6] == _BUSY + bytes([port])
    if packet.service in (TrpcService.RESPONSE_REQUEST, TrpcService.RESPONSE_UPDATE):
        return (
            packet.method_id in _PORT_OPERATIONS
            and bool(packet.extra)
            and packet.extra[0] == port
        )
    return _port_terminal(port, packet)


def _port_terminal(port: int, packet: TrpcPacket) -> bool:
    body = packet.extra
    if packet.service is not TrpcService.REPORT or not body or body[0] != port:
        return False
    match packet.method_id:
        case BridgeMethod.NORMAL_BLOCK_READ:
            return block_read_terminal(body)
        case BridgeMethod.NORMAL_STATUS_READ:
            return status_read_terminal(body)
        case BridgeMethod.NORMAL_BLOCK_EDIT:
            return block_edit_terminal(body)
        case (
            BridgeMethod.NORMAL_ANNOUNCE
            | BridgeMethod.NORMAL_DISCOVER
            | BridgeMethod.NORMAL_STAGE_COMMAND
            | BridgeMethod.NORMAL_SERVICE_FRAME
        ):
            return len(body) == _LINK_RESULT_BYTES
    return False


class _OccupiedPortError(NativePortBusyError):
    def __init__(self, rejection: TrpcPacket) -> None:
        super().__init__("gateway is busy; native operation was not accepted")
        self.reply = rejection


class _NativeResultTimeoutError(TimeoutError):
    def __init__(self, admission: TrpcPacket) -> None:
        super().__init__("timed out waiting for the admitted Normal operation result")
        self.reply = admission


@dataclass(frozen=True, slots=True)
class BridgeCapabilities:
    wire_version: int
    mode: BridgeMode
    ports: int
    features: BridgeFeature

    @property
    def field_ports(self) -> range:
        return range(self.ports)

    @property
    def error_sources(self) -> frozenset[ErrorSource]:
        return frozenset(
            src
            for src in ALL_SOURCES
            if src in self.field_ports or src is ErrorSource.GATEWAY
        )

    @classmethod
    def from_payload(cls, data: bytes, *, for_installation: bool = False) -> Self:
        if len(data) >= _CAPABILITY_BYTES:
            version, mode, ports = data[:3]
            flags = int.from_bytes(data[3:], "little")
            management_only = (mode, ports, flags) == (
                BridgeMode.NORMAL,
                0,
                BridgeFeature.ROM_UPDATE,
            )
            if mode in BridgeMode and (
                management_only or any(ports == t.ports for t in FirmwareTarget)
            ):
                # Identification and ROM handoff precede application negotiation.
                installable = (
                    for_installation
                    and version == _HANDOFF_VERSION
                    and flags & BridgeFeature.ROM_UPDATE
                )
                if version != WIRE_VERSION and not installable:
                    msg = (
                        f"unsupported custom bridge wire version {version}; "
                        f"expected {WIRE_VERSION}"
                    )
                    raise ProtocolError(msg)
                return cls(version, BridgeMode(mode), ports, BridgeFeature(flags))
        msg = f"invalid binary bridge capabilities: {data.hex()}"
        raise ProtocolError(msg)


@dataclass(frozen=True, slots=True)
class LinkServiceTiming:
    """Longest cooperative service pass and phase durations since boot, in us."""

    max_pass_us: int
    max_receive_us: int
    max_line_us: int
    max_host_us: int


@dataclass(frozen=True, slots=True)
class TransmitTimingMiss:
    """Last missed TX deadline, with a wrapping gateway uptime timestamp."""

    poll_gap_us: int
    lateness_us: int
    timestamp_ms: int


@dataclass(frozen=True, slots=True)
class PortTransmitTiming:
    """Active TX service interval (nominal 1250 us) and last deadline miss."""

    port: int
    max_poll_gap_us: int
    last_miss: TransmitTimingMiss | None


@dataclass(frozen=True, slots=True)
class _ExtensionCommand(TrpcCommand):
    """Opaque custom method body; vendor field shapes are unaffected."""

    payload: bytes = b""

    def to_message(self) -> TrpcPacket:
        return TrpcPacket(self.service_id, self.method_id, extra=self.payload)


@dataclass(frozen=True, slots=True)
class _ManagementMatch(ResponseMatch):
    prefix: bytes = b""
    sizes: tuple[int, ...] = ()
    port_key: bytes | None = None

    def matches(self, message: TrpcPacket) -> bool:
        if self.service_ids is None or message.service_id not in self.service_ids:
            return False
        if message.method_id == TrpcMethod.NULL_METHOD:
            return not message.extra
        if message.method_id == BridgeMethod.ERROR:
            return message.extra[:4] == self.method_id.to_bytes(
                4,
                "little",
            ) and message.extra[5:] == (self.port_key or b"")
        if self.port_key is not None:
            return (
                message.method_id == self.method_id and message.extra == self.port_key
            )
        return (
            ResponseMatch.matches(self, message)
            and message.extra.startswith(self.prefix)
            and (not self.sizes or len(message.extra) in self.sizes)
        )


class _Management:
    """Use with an open TekmarTn4Client. Does not open or replace its transport."""

    def __init__(self, client: TekmarTn4Client) -> None:
        self._session = client.session
        self._shared = client.shared_gateway

    def _subscription(self, caps: BridgeCapabilities, mask: int) -> int:
        if not self._shared:
            return mask
        if not caps.features & BridgeFeature.ADDITIVE_SUBSCRIPTIONS:
            msg = "shared monitoring requires additive gateway subscriptions"
            raise ProtocolError(msg)
        return mask | ADD_SUBSCRIPTION

    async def _exchange(
        self,
        command: TrpcCommand,
        *,
        prefix: bytes = b"",
        sizes: tuple[int, ...] = (),
    ) -> TrpcPacket:
        exchange = (
            self._session.update_response
            if command.service == TrpcService.UPDATE
            else self._session.request_response
        )
        match = _ManagementMatch.for_command(command)
        if (
            isinstance(command, _ExtensionCommand)
            and isinstance(command.method, BridgeMethod)
            and command.method.echoes_port_key
        ):
            match = replace(match, port_key=command.payload)
        packet = await exchange(
            command,
            response_match=replace(match, prefix=prefix, sizes=sizes)
            if prefix or sizes
            else match,
        )
        if packet is None:
            msg = f"no reply to management method {int(command.method):#x}"
            raise TimeoutError(msg)
        if packet.method_id == BridgeMethod.ERROR:
            reason = packet.extra[4:5]
            if reason == _BUSY:
                if command.method in _PORT_OPERATIONS:
                    raise _OccupiedPortError(packet)
                msg = "gateway is busy; management operation was not accepted"
                if command.method is BridgeMethod.NORMAL_IDENTITY:
                    raise NativePortBusyError(msg)
            elif reason == b"\x02":
                msg = "gateway rejected the management service or payload"
            elif reason == b"\x03":
                msg = "management operation is unavailable in the current gateway mode"
            else:
                msg = f"unexpected management error: {reason.hex()}"
            raise ProtocolError(msg)
        return packet

    async def _read_diagnostic(
        self,
        method: int,
        key: bytes,
        sizes: tuple[int, ...],
    ) -> TrpcPacket:
        """Ignore other hosts' selectors before consuming our pending reply."""
        return await self._exchange(
            _ExtensionCommand(TrpcService.REQUEST, method, payload=key),
            prefix=key if self._shared else b"",
            sizes=sizes if self._shared else (),
        )

    async def capabilities(self) -> BridgeCapabilities | None:
        """Return None only for a stock-style NullMethod, never on timeout."""
        reply = await self._exchange(TrpcCommand.request(BridgeMethod.CAPABILITIES))
        if reply.method_id == TrpcMethod.NULL_METHOD:
            return None
        return BridgeCapabilities.from_payload(reply.extra)


class ErrorReporting(_Management):
    """Custom gateway diagnostics available in either application mode."""

    async def _require(self) -> BridgeCapabilities:
        caps = await self.capabilities()
        if caps is None or not caps.features & BridgeFeature.ERROR_REPORTING:
            msg = "gateway does not advertise error reporting"
            raise ProtocolError(msg)
        return caps

    async def _command(self, service: TrpcService, data: bytes = b"") -> bytes:
        method = BridgeMethod.ERROR_REPORTING
        if service is TrpcService.REQUEST:
            reply = await self._read_diagnostic(
                method,
                data,
                (ERROR_COUNTER.size if data else 1,),
            )
        else:
            reply = await self._exchange(
                _ExtensionCommand(service, method, payload=data),
                prefix=data,
            )
        if reply.method_id != BridgeMethod.ERROR_REPORTING:
            msg = "error reporting method was not acknowledged"
            raise ProtocolError(msg)
        return reply.extra

    async def _mask(self) -> int:
        data = await self._command(TrpcService.REQUEST)
        if len(data) != 1 or data[0] >> len(ALL_SOURCES):
            msg = "invalid error reporting mask"
            raise ProtocolError(msg)
        return data[0]

    async def sources(self) -> frozenset[ErrorSource]:
        """Read the current selection without enabling reports."""
        with self._session.connection_scope():
            await self._require()
            mask = await self._mask()
        return frozenset(source for source in ALL_SOURCES if mask & (1 << source))

    async def counter(
        self,
        source: ErrorSource,
        reason: ErrorReason,
    ) -> GatewayErrorCounter:
        if not reason.supports(source):
            msg = f"{reason.name} does not apply to {source.name}"
            raise ValueError(msg)
        with self._session.connection_scope():
            await self._require()
            body = await self._command(TrpcService.REQUEST, bytes([source, reason]))
        value = GatewayErrorCounter.decode(body)
        if (value.source, value.reason) != (source, reason):
            msg = "gateway returned a different error counter"
            raise ProtocolError(msg)
        return value

    async def _set_mask(self, mask: int) -> None:
        value = bytes([mask])
        if await self._command(TrpcService.UPDATE, value) != value:
            msg = "error reporting mask was not acknowledged"
            raise ProtocolError(msg)

    async def set_sources(self, sources: Iterable[ErrorSource]) -> None:
        """Replace the selection; use an empty iterable to stop an orphaned stream."""
        mask = source_mask(sources)
        with (
            self._session.connection_scope(),
            self._session.error_packets(ErrorReports(mask)),
        ):
            await self._require()
            await self._set_mask(mask)

    @asynccontextmanager
    async def watch(
        self,
        sources: Iterable[ErrorSource] | None = None,
    ) -> AsyncIterator[ErrorReports]:
        """Watch selected totals; restore the previous mask only on exclusive links."""
        mask = source_mask(ALL_SOURCES if sources is None else sources)
        if not mask:
            msg = "select at least one error source"
            raise ValueError(msg)
        reports = ErrorReports(mask)
        with self._session.connection_scope(), self._session.error_packets(reports):
            generation = self._session.connection_generation
            caps = await self._require()
            supported = source_mask(caps.error_sources)
            if sources is None:
                mask = supported
            elif mask & ~supported:
                msg = "error source does not exist on this gateway"
                raise ValueError(msg)
            reports.select(mask, additive=self._shared)
            if self._shared:
                async with protect(
                    self._session.clients,
                    Subscriptions(error_mask=mask),
                ):
                    await self._set_mask(self._subscription(caps, mask))
                    yield reports
                return
            previous = await self._mask()

            async def restore() -> None:
                if (
                    self._session.connection_generation == generation
                    and self._session.is_open
                    and self._session.reader_error is None
                ):
                    await self._set_mask(previous)

            try:
                async with protect(
                    self._session.clients,
                    Subscriptions(error_mask=mask),
                ):
                    await self._set_mask(mask)
                    yield reports
            except BaseException as err:
                try:
                    await restore()
                except (OSError, TimeoutError, TekmarError) as cleanup:
                    err.add_note(f"Could not restore error reporting: {cleanup!r}")
                raise
            else:
                await restore()


class BridgeManagement(_Management):
    """Management extensions on an open session; none implicitly switch modes."""

    def __init__(self, client: TekmarTn4Client) -> None:
        super().__init__(client)
        self.error_reporting = ErrorReporting(client)
        self.traffic = TrafficCounters(self._traffic_request)
        self.status_cache = StatusCache(
            partial(
                self._directory_exchange,
                BridgeMethod.NORMAL_STATUS_CACHE,
                TrpcService.REQUEST,
            ),
            partial(
                self._directory_exchange,
                BridgeMethod.NORMAL_STATUS_CACHE,
                TrpcService.UPDATE,
            ),
        )
        self.block_cache = BlockCache(
            partial(
                self._directory_exchange,
                BridgeMethod.NORMAL_BLOCK_CACHE,
                TrpcService.REQUEST,
            ),
            partial(
                self._directory_exchange,
                BridgeMethod.NORMAL_BLOCK_CACHE,
                TrpcService.UPDATE,
            ),
        )
        self.presence = DeviceDirectory(
            partial(
                self._directory_exchange,
                BridgeMethod.NORMAL_PRESENCE,
                TrpcService.REQUEST,
            ),
            partial(
                self._directory_exchange,
                BridgeMethod.NORMAL_PRESENCE,
                TrpcService.UPDATE,
            ),
        )

    async def subscriptions(self) -> Subscriptions:
        """Read only the enabled MCU streams; peer requests are host-side."""
        reply = await self._exchange(
            _ExtensionCommand(
                TrpcService.REQUEST,
                BridgeMethod.NORMAL_SUBSCRIPTIONS,
                payload=b"",
            ),
        )
        state = Subscriptions.decode(reply.extra)
        if reply.method_id != BridgeMethod.NORMAL_SUBSCRIPTIONS or state is None:
            msg = "invalid Normal subscriptions response"
            raise ProtocolError(msg)
        return state

    async def _directory_exchange(
        self,
        method: BridgeMethod,
        service: TrpcService,
        body: bytes,
    ) -> bytes:
        reply = await self._exchange(
            _ExtensionCommand(service, method, payload=body),
            prefix=body or b"\0",
        )
        if reply.method_id != method:
            msg = f"gateway does not implement {method.name}"
            raise ProtocolError(msg)
        return reply.extra

    @asynccontextmanager
    async def watch_block_cache(
        self,
    ) -> AsyncIterator[AsyncIterator[BlockCacheSnapshot | CachedBlock | CacheRemoval]]:
        """Follow a snapshot and ordered changes without polling tN4."""
        async with (
            protect(self._session.clients, Subscriptions(block_cache=True)),
            watch_directory(
                self._session,
                BridgeMethod.NORMAL_BLOCK_CACHE,
                self.block_cache.follow,
            ) as stream,
        ):
            yield stream

    @asynccontextmanager
    async def watch_status_cache(
        self,
    ) -> AsyncIterator[AsyncIterator[StatusSnapshot | CachedStatus | CacheRemoval]]:
        """Subscribe to MCU operating samples, without initiating a tN4 query."""
        async with (
            protect(self._session.clients, Subscriptions(status_cache=True)),
            watch_directory(
                self._session,
                BridgeMethod.NORMAL_STATUS_CACHE,
                self.status_cache.follow,
            ) as stream,
        ):
            yield stream

    @asynccontextmanager
    async def watch_presence(
        self,
    ) -> AsyncIterator[AsyncIterator[PresenceSnapshot | PresenceEvent]]:
        """Subscribe before walking the MCU directory; leave shared reports enabled."""
        async with (
            protect(self._session.clients, Subscriptions(presence=True)),
            watch_directory(
                self._session,
                BridgeMethod.NORMAL_PRESENCE,
                # Keep the last delivered membership across subscription retries.
                partial(self.presence.follow, known=set()),
            ) as stream,
        ):
            yield stream

    async def _traffic_request(self, body: bytes) -> bytes:
        reply = await self._read_diagnostic(
            BridgeMethod.TRAFFIC_COUNTS,
            body,
            traffic_reply_sizes(body),
        )
        if reply.method_id != BridgeMethod.TRAFFIC_COUNTS:
            msg = "gateway does not implement traffic counters"
            raise ProtocolError(msg)
        return reply.extra

    async def _timing_request(self, body: bytes = b"") -> bytes:
        layout = PORT_TRANSMIT_TIMING if body else LINK_SERVICE_TIMING
        reply = await self._read_diagnostic(
            BridgeMethod.LINK_TIMING,
            body,
            (layout.size,),
        )
        if reply.method_id != BridgeMethod.LINK_TIMING:
            msg = "gateway does not implement link timing diagnostics"
            raise ProtocolError(msg)
        return reply.extra

    async def link_service_timing(self) -> LinkServiceTiming:
        """Read boot-lifetime service maxima without sending on tN4."""
        values = unpack_diagnostic(LINK_SERVICE_TIMING, await self._timing_request())
        return LinkServiceTiming(*values)

    async def port_transmit_timing(self, port: int) -> PortTransmitTiming:
        """Read the maximum half-bit service interval and last miss on one port."""
        if port not in TN4_PORTS:
            msg = f"invalid tN4 port: {port}"
            raise ValueError(msg)
        p, maximum, gap, late, ms = unpack_diagnostic(
            PORT_TRANSMIT_TIMING,
            await self._timing_request(bytes([port])),
        )
        if p != port or gap > maximum or (not late and (gap or ms)):
            msg = "invalid port transmit timing response"
            raise ProtocolError(msg)
        return PortTransmitTiming(
            p,
            maximum,
            TransmitTimingMiss(gap, late, ms) if late else None,
        )

    async def firmware_info(self) -> FirmwareInfo:
        reply = await self._exchange(TrpcCommand.request(BridgeMethod.BUILD))
        return decode_firmware_info(reply.extra)

    async def panel(self) -> PanelState:
        reply = await self._exchange(TrpcCommand.request(BridgeMethod.PANEL))
        return PanelState.decode(reply.extra)

    async def test_leds(self) -> None:
        reply = await self._exchange(TrpcCommand.update(BridgeMethod.LED_TEST))
        if reply.method_id != BridgeMethod.LED_TEST or reply.extra:
            msg = "gateway did not acknowledge the LED test"
            raise ProtocolError(msg)

    async def probe(self, *, duration: float = 1) -> tuple[int, ...]:
        check_capture_window(duration)

        async def counters() -> bytes:
            return (
                await self._exchange(TrpcCommand.request(BridgeMethod.COUNTERS))
            ).extra

        with self._session.connection_scope():
            caps = await self.capabilities()
            if caps is None:
                msg = "capture counters require custom firmware"
                raise ProtocolError(msg)
            return await sample_capture_counters(counters, caps.field_ports, duration)

    async def read_alert_inputs(self) -> tuple[AlertInputReading, ...]:
        """Read the three local 485 inputs in Normal mode without driving tN4."""
        with self._session.connection_scope():
            if (await self.firmware_info()).target != FirmwareTarget.GATEWAY_485.value:
                msg = "local alert inputs require a 485 gateway"
                raise ProtocolError(msg)
            readings = []
            for channel in AlertInput:
                reply = await self._read_diagnostic(
                    ALERT_INPUT_METHOD,
                    bytes([channel]),
                    (ALERT_READING_BYTES,),
                )
                reading = AlertInputReading.from_message(reply)
                if reading is None or reading.channel != channel:
                    msg = f"invalid reply for 485 alert input {channel.name}"
                    raise ProtocolError(msg)
                readings.append(reading)
        return tuple(readings)

    async def build_revision(self) -> str:
        return (await self.firmware_info()).revision or "unversioned"

    async def trace_state(self) -> NormalTraceState:
        """Read the active port mask and lifetime drop counts without enabling trace."""
        with self._session.connection_scope():
            await self._require_trace()
            return await self._trace_state()

    async def request_identity(self, path: Tn4Path) -> None:
        """Queue a block 00 read. Only the native peer's report identifies it."""
        body = bytes((path.port, path.subnet, path.address.block_node))
        reply = await self._exchange(
            _ExtensionCommand(
                TrpcService.REQUEST,
                BridgeMethod.NORMAL_IDENTITY,
                payload=body,
            ),
        )
        if reply.method_id != BridgeMethod.NORMAL_IDENTITY or reply.extra != body:
            msg = "gateway did not accept the targeted identity read"
            raise ProtocolError(msg)

    async def read_block(
        self,
        port: int,
        query: Tn4BlockQuery,
        *,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
    ) -> Tn4Frame:
        """Read one peer in Normal mode without relying on trace or cached replies."""
        if query.target.request_mask().bit_count() != 1:
            msg = "use read_block_group for multiple nodes"
            raise ValueError(msg)
        return (
            await self.read_block_group(port, query, timeout=timeout)
        ).require_report()

    def _check_edit_idle(self, port: int) -> None:
        if port in TN4_PORTS and self._session.normal_edit_locks[port].locked():
            msg = f"native operation in progress on port {port}"
            raise NativePortBusyError(msg)

    async def read_block_group(
        self,
        port: int,
        query: Tn4BlockQuery,
        *,
        source: Tn4Address = _GATEWAY_SOURCE,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        wait_for_edits: bool = False,
    ) -> NativeBlockBatch:
        """Read one native bitmap and retain distinct peer reports on gateway expiry."""
        _check_source(source)
        return await self._read_block(
            port,
            query,
            timeout,
            self._read_lock(port, wait_for_edits=wait_for_edits),
        )

    def _read_lock(self, port: int, *, wait_for_edits: bool) -> asyncio.Lock | None:
        if port not in TN4_PORTS:
            msg = "expected a physical tN4 port"
            raise ValueError(msg)
        if wait_for_edits:
            return self._session.normal_edit_locks[port]
        self._check_edit_idle(port)
        return None

    async def _read_block(
        self,
        port: int,
        query: Tn4BlockQuery,
        timeout: float,
        lock: asyncio.Lock | None = None,
    ) -> NativeBlockBatch:
        collector = BlockCollector(port, query)
        async with self._normal_events(
            BridgeMethod.NORMAL_BLOCK_READ,
            BridgeFeature.BLOCK_TRANSFERS,
            collector.key(),
            timeout,
            progress_timeout=True,
            lock=lock,
        ) as receive:
            while (result := collector.collect(await receive())) is None:
                pass
            return result

    @asynccontextmanager
    async def _block_editor(
        self,
        port: int,
        timeout: float,
        *,
        expected_identity: DeviceIdentity | None,
    ) -> AsyncIterator[NativeBlockEditor]:
        if port not in TN4_PORTS or not isfinite(timeout) or timeout <= 0:
            msg = "expected a physical port and a finite positive edit timeout"
            raise ValueError(msg)

        async def update(
            query: Tn4BlockQuery,
            before: Tn4Frame,
            proposed: Tn4Message,
        ) -> BlockDelivery:
            async with self._normal_events(
                BridgeMethod.NORMAL_BLOCK_EDIT,
                BridgeFeature.BLOCK_TRANSFERS,
                edit_key(port, query, before, proposed),
                timeout,
                service=TrpcService.UPDATE,
            ) as receive:
                return edit_result(port, await receive())

        with self._session.connection_scope():
            async with self._session.normal_edit_locks[port]:
                yield NativeBlockEditor(
                    Tn4Address(0, 0),
                    lambda query: self._read_block(port, query, timeout),
                    update,
                    timeout,
                    expected_identity,
                )

    async def write_block(
        self,
        port: int,
        query: Tn4BlockQuery,
        changes: Mapping[NativeField, int],
        *,
        expected_identity: DeviceIdentity | None = None,
        expected_report: Tn4Frame | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        """Preview or conditionally edit known fields, then read back from the peer."""
        if query.target.request_mask().bit_count() != 1:
            msg = "block edits require one target node"
            raise ValueError(msg)
        patch = BlockPatch.from_fields(query.block_id, changes)
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await editor.write(
                query,
                patch,
                preview=preview,
                expected_report=expected_report,
            )

    async def write_thermostat_mode(
        self,
        port: int,
        target: Tn4Address,
        mode: ThermostatMode,
        *,
        expected_identity: DeviceIdentity | None = None,
        expected_report: Tn4Frame | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await editor.write_mode(
                target,
                mode,
                preview=preview,
                expected_report=expected_report,
            )

    async def write_thermostat_target(
        self,
        port: int,
        target: Tn4Address,
        change: ThermostatTargetChange,
        *,
        expected_identity: DeviceIdentity | None = None,
        expected_report: Tn4Frame | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await edit_thermostat_target(
                editor,
                target,
                change,
                preview=preview,
                expected_report=expected_report,
            )

    async def write_snowmelt_setpoint(
        self,
        port: int,
        target: Tn4Address,
        block: SnowmeltBlock,
        celsius: float | None,
        *,
        expected_identity: DeviceIdentity | None = None,
        expected_application: SnowmeltApplication | None = None,
        expected_report: Tn4Frame | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        """Preview or verify a stored slab target without enabling a group."""
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await edit_snowmelt_setpoint(
                editor,
                target,
                block,
                celsius,
                expected_application=expected_application,
                expected_report=expected_report,
                preview=preview,
            )

    async def write_snowmelt_timer(
        self,
        setting: SnowmeltTimerSetting,
        minutes: int,
        *,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        """Recheck the reviewed route and dependencies before editing a stored timer."""
        async with self._block_editor(
            setting.report.port,
            timeout,
            expected_identity=setting.identity,
        ) as editor:
            return await edit_snowmelt_timer(editor, setting, minutes, preview=preview)

    async def write_snowmelt_scene_participation(
        self,
        port: int,
        target: Tn4Address,
        *,
        enabled: bool,
        expected_identity: DeviceIdentity,
        expected_report: Tn4Frame,
        expected_application_report: Tn4Frame,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        """Edit the reviewed 654 None/Away preference; never transmit a scene."""
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await edit_snowmelt_scene_participation(
                editor,
                target,
                enabled=enabled,
                expected_report=expected_report,
                expected_application_report=expected_application_report,
                preview=preview,
            )

    async def write_setpoint_target(
        self,
        port: int,
        target: Tn4Address,
        change: SetpointTargetChange,
        *,
        expected_identity: DeviceIdentity | None = None,
        expected_report: Tn4Frame | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        """Preview or verify one stored target on the specified 161/162 application."""
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await edit_setpoint_target(
                editor,
                target,
                change,
                preview=preview,
                expected_report=expected_report,
            )

    async def write_schedule_time(
        self,
        port: int,
        target: ScheduleTarget,
        change: ScheduleChange,
        *,
        expected_identity: DeviceIdentity | None = None,
        expected_config: ScheduleConfiguration | None = None,
        expected_report: Tn4Frame | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> NativeWriteResult:
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await edit_schedule_time(
                editor,
                target,
                change,
                preview=preview,
                expected_config=expected_config,
                expected_report=expected_report,
            )

    async def configure_schedule(
        self,
        port: int,
        target: ScheduleTarget,
        change: ScheduleSetupChange,
        *,
        expected_binding: ScheduleBinding | None = None,
        expected_config: ScheduleConfiguration | None = None,
        expected_identity: DeviceIdentity | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> ScheduleSetupResult:
        """Prepare or apply a weekly schedule without leaving Normal mode."""
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await edit_schedule_setup(
                editor,
                target,
                change,
                expected_binding=expected_binding,
                expected_config=expected_config,
                preview=preview,
            )

    async def read_status(
        self,
        port: int,
        query: NativeStatusQuery,
        *,
        source: Tn4Address = _GATEWAY_SOURCE,
        peer: Tn4Address | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        wait_for_edits: bool = False,
    ) -> NativeStatusBatch:
        """Read peer status without changing mode, trace or link-ACK settings."""
        _check_source(source)
        return await self._read_status(
            port,
            query,
            peer,
            timeout,
            self._read_lock(port, wait_for_edits=wait_for_edits),
        )

    async def _read_status(
        self,
        port: int,
        query: NativeStatusQuery,
        peer: Tn4Address | None,
        timeout: float,
        lock: asyncio.Lock | None = None,
    ) -> NativeStatusBatch:
        collector = StatusCollector(query, peer)
        async with self._normal_events(
            BridgeMethod.NORMAL_STATUS_READ,
            BridgeFeature.NORMAL_STATUS_READ,
            status_key(port, query, peer),
            timeout,
            progress_timeout=True,
            lock=lock,
        ) as receive:
            while True:
                batch = status_result(port, collector, await receive())
                if batch is not None:
                    return batch

    async def read_snowmelt_status(
        self,
        port: int,
        peer: Tn4Address,
        *,
        keys: bytes | None = None,
        all_keys: bool = False,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
    ) -> NativeStatusBatch:
        query = await snowmelt_status_query(
            peer,
            lambda block: self.read_block(port, block, timeout=timeout),
            keys,
            all_keys=all_keys,
        )
        return await self.read_status(port, query, peer=peer, timeout=timeout)

    async def active_operation_ports(self) -> frozenset[int]:
        """Read occupied Normal operation slots without driving any field bus."""
        method = BridgeMethod.NORMAL_OPERATIONS
        reply = await self._exchange(TrpcCommand.request(method))
        ports = decode_port_mask(reply.extra)
        if reply.method_id != method or ports is None:
            msg = "invalid Normal operation port mask"
            raise ProtocolError(msg)
        return ports

    async def _wait_for_port(
        self,
        port: int,
        events: ReportSubscription,
        reply: TrpcPacket,
    ) -> None:
        boundary = False
        while True:
            checkpoint = asyncio.timeout(_PORT_RECHECK_SECONDS)
            try:
                async with checkpoint:
                    async for packet in events:
                        if (
                            boundary
                            and reply.method_id
                            in {BridgeMethod.ERROR, packet.method_id}
                            and _port_terminal(port, packet)
                        ):
                            return
                        boundary |= packet is reply
            except TimeoutError:
                if not checkpoint.expired():
                    raise
                # Idle is ordered after the terminal, even if that report was lost.
                if port not in await self.active_operation_ports():
                    return
            else:
                msg = f"connection closed while waiting for port {port}"
                raise ConnectionClosedError(msg)

    @asynccontextmanager
    async def _hold_port_until_terminal(self, port: int) -> AsyncIterator[None]:
        # Arm before sending. A terminal can arrive in the same UART burst as
        # admission or rejection. Older completions do not release this waiter.
        with self._session.connection_scope():
            async with self._session.reports(
                include_matched=_PORT_OPERATIONS | {BridgeMethod.ERROR},
                predicate=lambda packet: _port_events(port, packet),
            ) as events:
                try:
                    yield
                except (_OccupiedPortError, _NativeResultTimeoutError) as err:
                    async with asyncio.timeout(DEFAULT_BLOCK_TIMEOUT):
                        await self._wait_for_port(port, events, err.reply)
                    raise

    async def send_announcement(
        self,
        port: int,
        message: Tn4Message,
        *,
        timeout: float = 15,
    ) -> TxResult | None:
        """Send one known announcement in Normal mode. None means it expired unsent."""
        self._check_edit_idle(port)
        return await self._announce(port, message, timeout)

    async def send_stage_command(
        self,
        port: int,
        command: StageCommand,
        selection: StageSelection,
        *,
        timeout: float = 15,
    ) -> TxResult | None:
        """Attempt one stage command. None is expiry without starting the send."""
        require_type(command, StageCommand)
        if port not in TN4_PORTS or not selection.nodes_mask:
            msg = (
                "a stage command requires a physical port and at least one target node"
            )
            raise ValueError(msg)
        self._check_edit_idle(port)
        key = bytes((port,)) + command.to_bytes(2, "little") + selection.payload
        async with self._normal_events(
            BridgeMethod.NORMAL_STAGE_COMMAND,
            BridgeFeature.NORMAL_STAGE_COMMAND,
            key,
            timeout,
            service=TrpcService.UPDATE,
        ) as receive:
            return self._link_result(port, await receive())

    async def send_service_frame(
        self,
        port: int,
        message: Tn4Message,
        *,
        timeout: float = 15,
    ) -> TxResult | None:
        """Send one known service frame without changing modes or assuming delivery."""
        if port not in TN4_PORTS or not service_frame_supported(
            message.message_id,
            message.payload,
        ):
            msg = "expected a physical port and a supported base service frame"
            raise ValueError(msg)
        self._check_edit_idle(port)
        key = bytes([port]) + message.to_bytes()
        async with self._normal_events(
            BridgeMethod.NORMAL_SERVICE_FRAME,
            BridgeFeature.NORMAL_SERVICE_FRAME,
            key,
            timeout,
            service=TrpcService.UPDATE,
        ) as receive:
            return self._link_result(port, await receive())

    async def discover_subnet(
        self,
        port: int,
        subnet: int,
        *,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        wait_for_edits: bool = False,
    ) -> TxResult | None:
        """Attempt one identity broadcast. Only peer RX identifies respondents."""
        if port not in TN4_PORTS:
            msg = "expected a physical port for discovery"
            raise ValueError(msg)
        key = bytes((port, Tn4Targets(subnet).subnet))
        async with self._normal_events(
            BridgeMethod.NORMAL_DISCOVER,
            BridgeFeature.NORMAL_DISCOVER,
            key,
            timeout,
            lock=self._read_lock(port, wait_for_edits=wait_for_edits),
        ) as receive:
            return self._link_result(port, await receive())

    async def _announce(
        self,
        port: int,
        message: Tn4Message,
        timeout: float,
    ) -> TxResult | None:
        if (
            port not in TN4_PORTS
            or message.source != Tn4Address(0, 0)
            or message.message_id
            not in (
                CLOCK_REPORT,
                GROUP_UPDATE,
                NETWORK_INIT_REQUEST,
                SCENE_REPORT,
                ZONE_ADJUSTMENT,
            )
            or message.priority != int(message.message_id == NETWORK_INIT_REQUEST)
        ):
            msg = "invalid port, message, priority or source for a Normal announcement"
            raise ValueError(msg)
        key = bytes([port]) + message.message_id.to_bytes(2, "little") + message.payload
        async with self._normal_events(
            BridgeMethod.NORMAL_ANNOUNCE,
            BridgeFeature.NORMAL_ANNOUNCE,
            key,
            timeout,
            service=TrpcService.UPDATE,
        ) as receive:
            return self._link_result(port, await receive())

    @staticmethod
    def _link_result(port: int, data: bytes) -> TxResult | None:
        if len(data) != _LINK_RESULT_BYTES or data[0] != port:
            msg = "invalid Normal transmit result"
            raise ProtocolError(msg)
        return tx_outcome(port, data[1])

    async def set_snowmelt_group(
        self,
        port: int,
        target: Tn4Address,
        operation: SnowmeltOperation,
        *,
        enabled: bool,
        expected_identity: DeviceIdentity | None = None,
        expected_group: int | None = None,
        expected_zone: int | None = None,
        timeout: float = DEFAULT_BLOCK_TIMEOUT,
        preview: bool = True,
    ) -> SnowmeltGroupResult:
        """Read the live binding and query that zone's state after an explicit send."""
        async with self._block_editor(
            port,
            timeout,
            expected_identity=expected_identity,
        ) as editor:
            return await apply_snowmelt_group(
                editor,
                lambda message: self._announce(port, message, timeout),
                lambda query: self._read_status(port, query, target, timeout),
                target,
                operation,
                enabled=enabled,
                expected_group=expected_group,
                expected_zone=expected_zone,
                preview=preview,
            )

    @asynccontextmanager
    async def _normal_events(
        self,
        method: BridgeMethod,
        feature: BridgeFeature,
        key: bytes,
        timeout: float,
        *,
        service: TrpcService = TrpcService.REQUEST,
        progress_timeout: bool = False,
        lock: asyncio.Lock | None = None,
    ) -> AsyncIterator[Callable[[], Awaitable[bytes]]]:
        if not isfinite(timeout) or timeout <= 0:
            msg = "Normal operation timeout must be finite and positive"
            raise ValueError(msg)
        command = _ExtensionCommand(service, method, payload=key)
        session = self._session
        with session.connection_scope():
            async with (
                asyncio.timeout(timeout) as admission,
                lock or nullcontext(),
                session.reports(
                    include_matched=frozenset({command.method_id}),
                    predicate=lambda packet: (
                        packet.method_id == command.method_id
                        and packet.extra[:1] == key[:1]
                    ),
                ) as events,
            ):
                # Fence abandoned admission replies without waiting on other ports.
                async with session.normal_operation_admission:
                    caps = await self.capabilities()
                    if (
                        caps is None
                        or caps.mode != BridgeMode.NORMAL
                        or not caps.features & feature
                    ):
                        msg = f"gateway does not support {method.name} in Normal mode"
                        raise ProtocolError(msg)
                    ack = await self._exchange(command)
                    if ack.method_id != command.method_id or ack.extra != key:
                        msg = "gateway did not acknowledge this Normal operation"
                        raise ProtocolError(msg)
                # From the matched acknowledgement on, use the result/progress window.
                admission.reschedule(None)

                async def receive() -> bytes:
                    if progress_timeout:
                        deadline.reschedule(asyncio.get_running_loop().time() + timeout)
                    async for packet in events:
                        if (
                            packet.service is TrpcService.REPORT
                            and packet.extra[:1] == key[:1]
                        ):
                            return packet.extra
                    msg = "connection closed before the Normal operation result"
                    raise ConnectionClosedError(msg)

                deadline = asyncio.timeout(timeout)
                try:
                    async with deadline:
                        async for packet in events:
                            if packet is ack:
                                yield receive
                                return
                except TimeoutError as err:
                    if deadline.expired():
                        raise _NativeResultTimeoutError(ack) from err
                    raise
        msg = "connection closed before Normal operation admission"
        raise ConnectionClosedError(msg)

    async def _trace_state(self) -> NormalTraceState:
        reply = await self._exchange(TrpcCommand.request(BridgeMethod.NORMAL_TRACE))
        if reply.method_id != BridgeMethod.NORMAL_TRACE:
            msg = "invalid Normal trace state"
            raise ProtocolError(msg)
        mask, *counts = unpack_diagnostic(TRACE_STATE, reply.extra)
        if mask >= 1 << len(TN4_PORTS):
            msg = "invalid Normal trace port mask"
            raise ProtocolError(msg)
        return NormalTraceState(mask, tuple(counts))

    async def _require_trace(
        self,
        features: BridgeFeature = BridgeFeature.NORMAL_TRACE,
    ) -> BridgeCapabilities:
        caps = await self.capabilities()
        if (
            caps is None
            or caps.mode != BridgeMode.NORMAL
            or caps.features & features != features
        ):
            msg = "Normal trace requires capable custom firmware in Normal mode"
            raise ProtocolError(msg)
        return caps

    async def stop_trace(self) -> NormalTraceState:
        """Disable an orphaned trace after a debugger disconnected."""
        with self._session.connection_scope():
            await self._require_trace()
            await self._set_trace_mask(0)
            return await self._trace_state()

    async def _set_trace_mask(self, mask: int) -> None:
        data = bytes([mask])
        reply = await self._exchange(
            _ExtensionCommand(
                TrpcService.UPDATE,
                BridgeMethod.NORMAL_TRACE,
                payload=data,
            ),
            prefix=data,
        )
        if reply.method_id != BridgeMethod.NORMAL_TRACE or reply.extra != data:
            msg = "Normal trace mask was not acknowledged"
            raise ProtocolError(msg)

    @staticmethod
    def _trace_mask(ports: Iterable[int]) -> int:
        mask = 0
        for port in ports:
            if port not in TN4_PORTS:
                msg = f"invalid trace port {port}"
                raise ValueError(msg)
            mask |= 1 << port
        if not mask:
            msg = "select at least one trace port"
            raise ValueError(msg)
        return mask

    @staticmethod
    def _trace_ack(mask: int) -> Packet:
        return (
            _ExtensionCommand(
                TrpcService.RESPONSE_UPDATE,
                BridgeMethod.NORMAL_TRACE,
                payload=bytes([mask]),
            )
            .to_message()
            .to_packet()
        )

    @asynccontextmanager
    async def trace(
        self,
        ports: Iterable[int] | None = None,
        *,
        backlog: int = 512,
    ) -> AsyncIterator[NormalTrace]:
        """Trace an open Normal session without changing its operating mode."""
        trace = NormalTrace(backlog)
        async with self._capture(
            trace,
            None if ports is None else self._trace_mask(ports),
        ):
            yield trace

    @asynccontextmanager
    async def peer_capture(
        self,
        ports: Iterable[int] | None = None,
        *,
        backlog: int = 512,
    ) -> AsyncIterator[NormalPeerCapture]:
        """Receive peers and ordered loss notices without sending on tN4."""
        mask = self._trace_mask(ports) if ports is not None else 0
        peers = NormalPeerCapture(backlog, mask, self._trace_ack(mask))
        async with self._capture(peers, mask if ports is not None else None):
            yield peers

    @asynccontextmanager
    async def native_session(
        self,
        ports: Iterable[int] | None = None,
        *,
        backlog: int = 512,
        follow_trace: bool = False,
    ) -> AsyncIterator[NormalNativeSession]:
        """Borrow native reads and peer trace on this Normal connection."""
        if follow_trace:
            with self._session.connection_scope():
                caps = await self._require_trace(
                    BridgeFeature.NORMAL_TRACE | BridgeFeature.ORDERED_TRACE_GAPS,
                )
                mask = self._trace_mask(caps.field_ports if ports is None else ports)
                peers = NormalPeerCapture(backlog, mask, None)
                with self._session.trace_packets(peers, follow=True):
                    before = await self._trace_state()
                    if mask & ~before.port_mask:
                        msg = "enable monitoring on the requested trace ports first"
                        raise ProtocolError(msg)
                    async with protect(
                        self._session.clients,
                        Subscriptions(trace_mask=mask),
                    ):
                        yield NormalNativeSession(self, peers)
                    after = await self._trace_state()
                    if mask & ~after.port_mask:
                        msg = "requested ports stopped tracing during capture"
                        raise ProtocolError(msg)
                    peers.gateway_drops = self._drop_delta(before, after)
            return
        async with self.peer_capture(ports, backlog=backlog) as peers:
            yield NormalNativeSession(self, peers)

    @staticmethod
    def _drop_delta(
        before: NormalTraceState,
        after: NormalTraceState,
    ) -> tuple[int, ...]:
        deltas = tuple(
            b - a
            for a, b in zip(before.gateway_drops, after.gateway_drops, strict=True)
        )
        if any(d < 0 for d in deltas):
            msg = "lifetime trace drop count decreased during capture"
            raise ProtocolError(msg)
        return deltas

    @asynccontextmanager
    async def _capture(
        self,
        trace: NormalTrace | NormalPeerCapture,
        mask: int | None,
    ) -> AsyncIterator[None]:
        if self._shared and isinstance(trace, NormalTrace):
            trace.port_mask = mask
        with self._session.connection_scope(), self._session.trace_packets(trace):
            required = BridgeFeature.NORMAL_TRACE
            if isinstance(trace, NormalPeerCapture):
                required |= BridgeFeature.ORDERED_TRACE_GAPS
            caps = await self._require_trace(required)
            supported = self._trace_mask(caps.field_ports)
            if mask is None:
                mask = supported
            elif mask & ~supported:
                msg = "trace port does not exist on this gateway"
                raise ValueError(msg)
            request = self._subscription(caps, mask)
            if isinstance(trace, NormalPeerCapture):
                trace.start_at(mask, self._trace_ack(request))
            before = await self._trace_state()

            async def finish() -> None:
                if self._session.is_open and self._session.reader_error is None:
                    if not self._shared:
                        if isinstance(trace, NormalPeerCapture):
                            trace.stop_at(self._trace_ack(before.port_mask))
                        await self._set_trace_mask(before.port_mask)
                    after = await self._trace_state()
                    trace.gateway_drops = self._drop_delta(before, after)

            try:
                async with protect(
                    self._session.clients,
                    Subscriptions(trace_mask=mask),
                ):
                    await self._set_trace_mask(request)
                    yield
            except BaseException as err:
                try:
                    await finish()
                except (OSError, TimeoutError, TekmarError) as cleanup:
                    err.add_note(f"Could not finish Normal trace: {cleanup!r}")
                raise
            else:
                await finish()

    async def enter_update_mode(self) -> None:
        """Request ROM ISP once. The caller must still verify the ROM part ID."""
        caps = await self.capabilities()
        if caps is None or not caps.features & BridgeFeature.ROM_UPDATE:
            msg = "gateway did not advertise the firmware update extension"
            raise ProtocolError(msg)
        reply = await self._exchange(TrpcCommand.update(BridgeMethod.ENTER_UPDATE))
        if reply.method_id != BridgeMethod.ENTER_UPDATE or reply.extra:
            msg = "gateway did not acknowledge ROM handoff"
            raise ProtocolError(msg)
