"""Async binary tRPC management and opaque type-1 tN4 records."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from functools import partial
from typing import TYPE_CHECKING

from ._bridge_diagnostics import PORT_DROPS
from ._isp_io import listen_before_probe
from ._update_watch import manual_handoff, update_notice
from .client import TekmarTn4Client
from .client_presence import ClientPresence, new_session_id
from .constants import TN4_PORTS
from .exceptions import (
    ConnectionClosedError,
    ProtocolError,
    StockFirmwareError,
    TekmarError,
    UpdateInProgressError,
)
from .management import (
    BridgeCapabilities,
    BridgeFeature,
    BridgeManagement,
    BridgeMethod,
    BridgeMode,
    PanelState,
    check_capture_window,
    decode_firmware_info,
    sample_capture_counters,
    unpack_diagnostic,
)
from .protocol.bridge import ALL_STREAMS, ClientRole, UpdatePhase, UpdateSession
from .protocol.packet import TYPE_TN4, TYPE_TRPC, Packet
from .protocol.tpck import TpckParser, serialize
from .protocol.trpc import TrpcMethod, TrpcService
from .raw import BaseRawDispatcher, PortDiagnostic, RawDispatcher
from .wire_trace import current_observer

if TYPE_CHECKING:
    from collections.abc import (
        AsyncIterator,
        Awaitable,
        Callable,
        Coroutine,
        Iterable,
        Iterator,
    )
    from contextlib import AbstractAsyncContextManager

    from ._firmware_info import FirmwareInfo
    from ._wire import GatewayEndpoint, Wire
    from .raw import BaseRawStream, BridgeStream
    from .transport import PacketTransport

_BAUD_PROBE_INTERVAL = 0.2
_BAUD_PROBE_RETRIES = 5
_BUSY_RETRY_INTERVAL = 0.025
_RAW_EXTENSIONS = 1
_MANUAL_HANDOFF = bytes([TrpcService.UPDATE]) + BridgeMethod.ENTER_UPDATE.to_bytes(
    4,
    "little",
)


def _normal_client(
    transport: PacketTransport,
    *,
    can_reconnect: bool,
) -> TekmarTn4Client:
    return TekmarTn4Client(
        transport,
        can_reconnect=can_reconnect,
        # An attached custom gateway might be fanned out even over serial.
        shared_gateway=True,
        reports_configured_mode=True,
        readback_methods=frozenset(
            {
                TrpcMethod.MODE_SETTING,
                TrpcMethod.SETPOINT_DEVICE,
                TrpcMethod.HEAT_SETPOINT,
                TrpcMethod.COOL_SETPOINT,
                TrpcMethod.SLAB_SETPOINT,
                TrpcMethod.FAN_PERCENT,
                TrpcMethod.HUMIDITY_SET_MIN,
                TrpcMethod.HUMIDITY_SET_MAX,
            },
        ),
    )


class _NullCapabilitiesError(ProtocolError):
    """The extension request received the stock unknown-method reply."""


async def _finish_transition(exchange: Coroutine[object, object, None]) -> None:
    """Settle one bounded exchange before releasing the reader to a new dialect."""
    task = asyncio.create_task(exchange)
    cancelled = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as err:
            cancelled = err
        except Exception:  # noqa: BLE001
            break  # Retrieve the exchange error below, unless the caller cancelled.
    if cancelled is not None:
        if not task.cancelled():
            task.exception()
        raise cancelled
    task.result()


class BridgeClient:
    """Negotiated binary application connection. Use open_gateway for its lifetime."""

    def __init__(self, wire: Wire) -> None:
        self._wire = wire
        self._parser = TpckParser(strict_checksum=True)
        self._pending: Iterator[int] = iter(())
        self._busy = asyncio.Lock()
        self._features = BridgeFeature(0)
        self._ports = TN4_PORTS
        self._observer = current_observer()
        self._updater: int | None = None
        self._manual_isp = False

    @property
    def field_ports(self) -> range:
        """Physical buses on the identified gateway."""
        return self._ports

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[None]:
        if self._busy.locked() or self._wire.writer.is_closing():
            msg = "bridge is busy or closed"
            raise ProtocolError(msg)
        async with self._busy:
            try:
                yield
            except BaseException:
                self._wire.writer.close()
                raise

    async def _next_packet(self) -> Packet:
        if self._wire.paused:
            await self._wire.updates.wait(self._wire.reader, bytes(self._pending))
            msg = "gateway updated; reconnect to resynchronize"
            raise UpdateInProgressError(msg)
        while True:
            # A mode acknowledgement and the first new-dialect frame can share
            # a single read. Leave the unread bytes for the next packet.
            for byte in self._pending:
                if (packet := self._parser.feed(byte)) is not None:
                    self._observe(packet, outbound=False)
                    if (notice := update_notice(packet)) is not None:
                        if (
                            notice.phase is UpdatePhase.ACQUIRE
                            and notice.owner != self._updater
                        ):
                            self._stand_down(notice.owner)
                    elif manual_handoff(packet) and not self._manual_isp:
                        self._stand_down(None)
                    return packet
            try:
                chunk = await self._wire.reader.read(256)
            except OSError as err:
                msg = f"gateway read failed: {err}"
                raise ConnectionClosedError(msg) from err
            if not chunk:
                msg = "gateway disconnected"
                raise ConnectionClosedError(msg)
            self._pending = iter(chunk)

    def _stand_down(self, owner: int | None) -> None:
        self._wire.paused = True
        self._wire.updates.begin(owner)

    def _observe(self, packet: Packet, *, outbound: bool) -> None:
        if self._observer is not None:
            self._observer(packet, outbound, self._parser.literal_header)

    async def _write_packet(self, packet: Packet) -> None:
        self._check_ownership()
        if packet.type == TYPE_TRPC and packet.data == _MANUAL_HANDOFF:
            self._manual_isp = True
        self._observe(packet, outbound=True)
        try:
            await self._wire.write(
                serialize(packet, literal_header=self._parser.literal_header),
            )
        except OSError as err:
            msg = f"gateway write failed: {err}"
            raise ConnectionClosedError(msg) from err

    async def _write_raw(self, body: bytes) -> None:
        await self._write_packet(Packet(TYPE_TN4, body))

    async def _call(
        self,
        method: BridgeMethod | TrpcMethod,
        body: bytes = b"",
        *,
        update: bool = False,
        consume: Callable[[Packet], object] | None = None,
    ) -> bytes:
        service = TrpcService.UPDATE if update else TrpcService.REQUEST
        response = (
            TrpcService.RESPONSE_UPDATE if update else TrpcService.RESPONSE_REQUEST
        )
        key = method.to_bytes(4, "little")
        request = Packet(TYPE_TRPC, bytes([service]) + key + body)
        async with asyncio.timeout(5):
            await self._write_packet(request)
            while True:
                packet = await self._next_packet()
                self._check_ownership()
                if packet.type != TYPE_TRPC:
                    if consume and packet.type == TYPE_TN4:
                        consume(packet)
                    continue
                header, payload = packet.data[:5], packet.data[5:]
                if header == bytes([response]) + key:
                    if (
                        method is BridgeMethod.STATS
                        and self._wire.shared
                        and (payload[:1] != body or len(payload) != PORT_DROPS.size)
                    ):
                        continue
                    if (
                        method is BridgeMethod.UPDATE_SESSION
                        and payload[1:] != body[1:]
                    ):
                        continue
                    return payload
                if header == bytes([response]) + bytes(4):
                    msg = "gateway does not implement this extension"
                    if method is BridgeMethod.CAPABILITIES and not payload:
                        raise _NullCapabilitiesError(msg)
                    raise ProtocolError(msg)
                if (
                    header
                    == bytes([response]) + BridgeMethod.ERROR.to_bytes(4, "little")
                    and payload[:4] == key
                ):
                    if payload[4:] == b"\x01" and method in {
                        BridgeMethod.MODE,
                        BridgeMethod.ENTER_UPDATE,
                    }:
                        # Busy explicitly rejects the transition before it takes effect.
                        if method is BridgeMethod.ENTER_UPDATE:
                            await self._listen_for_grant(_BUSY_RETRY_INTERVAL)
                        else:
                            await asyncio.sleep(_BUSY_RETRY_INTERVAL)
                        await self._write_packet(request)
                        continue
                    msg = f"bridge management rejection: {payload[4:].hex()}"
                    raise ProtocolError(msg)

    def _check_ownership(self) -> None:
        if self._wire.paused:
            msg = "another client acquired the firmware update"
            raise UpdateInProgressError(msg)

    async def _listen_for_grant(self, delay: float) -> None:
        """Drain queued replies before sending. Never retry over a partial grant."""
        self._check_ownership()
        while True:
            timer = asyncio.timeout(delay)
            try:
                async with timer:
                    while True:
                        await self._next_packet()
                        self._check_ownership()
            except TimeoutError:
                if not timer.expired():
                    raise
            if not self._parser.in_frame:
                return
            # Finish the split frame under the transaction deadline, then
            # drain any other packets that came in with the rest of it.
            await self._next_packet()
            self._check_ownership()
            delay = 0

    async def _probe_capabilities(self) -> bytes:
        # The first probe can be lost at the old speed and the next can
        # supply timing only. Never replay an uncertain device write.
        for _ in range(_BAUD_PROBE_RETRIES):
            deadline = asyncio.timeout(_BAUD_PROBE_INTERVAL)
            try:
                async with deadline:
                    return await self._call(BridgeMethod.CAPABILITIES)
            except TimeoutError:
                if not deadline.expired():
                    raise
        return await self._call(BridgeMethod.CAPABILITIES)

    async def identify(self, *, for_installation: bool = False) -> BridgeCapabilities:
        """Negotiate the current custom protocol and its active framing mode."""
        async with self._transaction():
            if self._wire.shared and not self._wire.listened:
                await listen_before_probe(self._wire)
            # A reconnect may start in Raw mode. Discard pre-negotiation
            # checksum failures; the capabilities reply has the same framing.
            self._parser.strict_checksum = False
            try:
                data = await self._probe_capabilities()
            except _NullCapabilitiesError as err:
                version = await self._call(TrpcMethod.PROTOCOL_VERSION, bytes(2))
                if version in (b"\x01\0", b"\x02\0", b"\x03\0"):
                    msg = "stock tHA firmware has no command to enter the bootloader"
                    raise StockFirmwareError(msg) from err
                msg = "unrecognized tHA protocol version after NullMethod"
                raise ProtocolError(msg) from err
            finally:
                self._parser.strict_checksum = True
            caps = BridgeCapabilities.from_payload(
                data,
                for_installation=for_installation,
            )
            self._features = caps.features
            self._ports = caps.field_ports
            self._parser.literal_header = caps.mode is BridgeMode.RAW
            return caps

    async def enter_update_mode(self) -> None:
        async with self._transaction():
            if not self._features & BridgeFeature.ROM_UPDATE or await self._call(
                BridgeMethod.ENTER_UPDATE,
                update=True,
            ):
                msg = "gateway did not confirm firmware update handoff"
                raise ProtocolError(msg)

    async def acquire_update(self) -> int:
        """Acquire and enter ROM atomically. Never retry an ambiguous handoff."""
        required = BridgeFeature.ROM_UPDATE | BridgeFeature.UPDATE_SESSION
        if self._features & required != required:
            msg = "gateway does not support coordinated updates"
            raise ProtocolError(msg)
        owner = new_session_id()
        request = UpdateSession(UpdatePhase.ACQUIRE, owner).encode()
        busy = UpdateSession(UpdatePhase.BUSY, owner).encode()
        async with self._transaction(), asyncio.timeout(5):
            await self._listen_for_grant(0)
            self._updater = owner
            while True:
                result = await self._call(
                    BridgeMethod.UPDATE_SESSION,
                    request,
                    update=True,
                )
                if result == request:
                    return owner
                if result != busy:
                    msg = "invalid update grant"
                    raise ProtocolError(msg)
                await self._listen_for_grant(_BUSY_RETRY_INTERVAL)

    async def complete_update(self, owner: int) -> None:
        """Relay completion after verifying the booted build."""
        body = UpdateSession(UpdatePhase.COMPLETE, owner).encode()
        async with self._transaction():
            if await self._call(BridgeMethod.UPDATE_SESSION, body, update=True) != body:
                msg = "gateway did not confirm update completion"
                raise ProtocolError(msg)

    async def firmware_info(self) -> FirmwareInfo:
        async with self._transaction():
            return decode_firmware_info(await self._call(BridgeMethod.BUILD))

    async def revision(self) -> str | None:
        return (await self.firmware_info()).revision

    async def panel(self) -> PanelState:
        async with self._transaction():
            return PanelState.decode(await self._call(BridgeMethod.PANEL))

    async def test_leds(self) -> None:
        async with self._transaction():
            await self._call(BridgeMethod.LED_TEST, update=True)

    async def probe(self, *, duration: float = 1) -> tuple[int, ...]:
        check_capture_window(duration)
        async with self._transaction():
            return await sample_capture_counters(
                partial(self._call, BridgeMethod.COUNTERS),
                self._ports,
                duration,
            )

    async def _set_byte(
        self,
        method: BridgeMethod,
        setting: int,
        consume: Callable[[Packet], object] | None = None,
    ) -> None:
        value = bytes([setting])
        if await self._call(method, value, update=True, consume=consume) != value:
            msg = f"{method.name} change not acknowledged"
            raise ProtocolError(msg)

    async def _set_mode(
        self,
        mode: BridgeMode,
        consume: Callable[[Packet], object] | None = None,
        *,
        extended: bool = False,
    ) -> None:
        raw = mode is BridgeMode.RAW
        value = bytes((mode, _RAW_EXTENSIONS if extended else 0))
        if (
            await self._call(BridgeMethod.MODE, value, update=True, consume=consume)
            != value
        ):
            msg = "bridge mode change not acknowledged"
            raise ProtocolError(msg)
        self._parser.literal_header = raw

    @asynccontextmanager
    async def _normal_transport(
        self,
        *,
        select_mode: bool,
    ) -> AsyncIterator[_SessionTransport]:
        async with self._transaction():
            if select_mode:
                await self._set_mode(BridgeMode.NORMAL)
            elif self._parser.literal_header:
                msg = "gateway is in Raw mode; refusing implicit takeover"
                raise ConnectionClosedError(msg)
            transport = self._session_transport()
            try:
                yield transport
            finally:
                await transport.close()

    def _session_transport(self) -> _SessionTransport:
        return _SessionTransport(self._next_packet, self._write_packet, self._wire)

    @asynccontextmanager
    async def normal(
        self,
        *,
        select_mode: bool = False,
        role: ClientRole = ClientRole.PYTHON,
    ) -> AsyncIterator[TekmarTn4Client]:
        """Borrow the link for tRPC. Only select_mode=True can take over Raw."""
        async with self._normal_transport(select_mode=select_mode) as transport:
            client = _normal_client(transport, can_reconnect=False)
            client.session.clients = self._presence(role)
            async with client:
                yield client

    @asynccontextmanager
    async def diagnostics(
        self,
        *,
        role: ClientRole = ClientRole.PYTHON,
    ) -> AsyncIterator[BridgeManagement]:
        """Use the current mode for diagnostics without selecting a mode or ACKs."""
        if self._parser.literal_header:
            # Drain captures while reading tRPC without taking over the Raw stream.
            async with (
                self._transaction(),
                self._raw_client(lambda _: None, lambda _: None) as client,
            ):
                yield BridgeManagement(client)
        else:
            async with self.normal(role=role) as client:
                yield BridgeManagement(client)

    def _presence(self, role: ClientRole) -> ClientPresence | None:
        if self._features & BridgeFeature.NORMAL_SUBSCRIPTIONS:
            return ClientPresence(role)
        return None

    @classmethod
    def reconnecting_normal(
        cls,
        endpoint: GatewayEndpoint,
        *,
        role: ClientRole = ClientRole.PYTHON,
    ) -> TekmarTn4Client:
        """Reopen the running Normal application without provisioning firmware."""

        @asynccontextmanager
        async def connect() -> AsyncIterator[_SessionTransport]:
            async with endpoint.connect() as wire:
                bridge = cls(wire)
                await bridge.identify()
                async with bridge._normal_transport(select_mode=False) as transport:
                    client.session.clients = bridge._presence(role)
                    yield transport

        client = _normal_client(_EndpointTransport(connect), can_reconnect=True)
        return client

    @asynccontextmanager
    async def _raw_mode(
        self,
        consume: Callable[[Packet], None],
        *,
        extended: bool,
    ) -> AsyncIterator[None]:
        if not self._features & BridgeFeature.RAW:
            msg = "gateway did not advertise binary Raw support"
            raise ProtocolError(msg)
        # Raw changes framing for every listener. Borrow the reader for one
        # last Normal query before handing it to the Raw dispatcher.
        if not self._parser.literal_header and (
            peers := self._presence(ClientRole.PYTHON)
        ):
            probe = _normal_client(self._session_transport(), can_reconnect=False)
            probe.session.clients = peers
            async with probe:
                await peers.query()
                peers.check(ALL_STREAMS)
        entered = False

        async def enter() -> None:
            nonlocal entered
            await self._set_mode(BridgeMode.RAW, extended=extended)
            entered = True

        try:
            await _finish_transition(enter())
            yield
        except BaseException:
            if (
                entered
                and not self._wire.reader.at_eof()
                and not self._wire.writer.is_closing()
            ):
                with suppress(OSError, TekmarError):
                    await _finish_transition(self._set_mode(BridgeMode.NORMAL, consume))
            raise
        else:
            await _finish_transition(self._set_mode(BridgeMode.NORMAL, consume))

    def _raw_client(
        self,
        feed: Callable[[Packet], None],
        fail: Callable[[Exception], None],
    ) -> TekmarTn4Client:
        async def receive_control() -> Packet:
            # The tRPC session owns the only physical reader in both modes.
            try:
                while (packet := await self._next_packet()).type == TYPE_TN4:
                    feed(packet)
            except Exception as err:
                fail(err)
                raise
            return packet

        return TekmarTn4Client(
            _SessionTransport(receive_control, self._write_packet, self._wire),
            shared_gateway=self._wire.shared,
            can_reconnect=False,
        )

    @asynccontextmanager
    async def base_stream(
        self,
        *,
        capture_backlog: int = 512,
    ) -> AsyncIterator[BaseRawStream]:
        """Borrow the 485 base dialect: native capture and unconfirmed submissions."""
        stream = BaseRawDispatcher(self._write_raw, capture_backlog, self._ports)
        client = self._raw_client(stream.feed, stream.finish)
        async with (
            self._transaction(),
            self._raw_mode(stream.feed, extended=False),
            client,
        ):
            try:
                yield stream
            finally:
                stream.finish()

    @asynccontextmanager
    async def stream(
        self,
        *,
        diagnostics: bool = True,
        ack_ports: Iterable[int] = (),
        capture_backlog: int = 512,
    ) -> AsyncIterator[BridgeStream]:
        ack_mask = 0
        for port in ack_ports:
            if port not in self._ports:
                msg = f"invalid ACK port {port}"
                raise ValueError(msg)
            ack_mask |= 1 << port
        # The dispatcher and management share this client's one wire reader.
        stream = RawDispatcher(self._write_raw, capture_backlog, self._ports)
        client = self._raw_client(stream.feed, stream.fail)
        async with self._transaction():
            try:
                async with self._raw_mode(stream.feed, extended=True):
                    await self._set_byte(BridgeMethod.ACK_MASK, ack_mask, stream.feed)
                    with stream.active(BridgeManagement(client)):
                        async with client:
                            yield stream
                stream.check_drained()
                if diagnostics:
                    for p in self._ports:
                        port, valid, invalid = unpack_diagnostic(
                            PORT_DROPS,
                            await self._call(BridgeMethod.STATS, bytes([p])),
                        )
                        if p != port:
                            msg = "drop counter port mismatch"
                            raise ProtocolError(msg)
                        stream.diagnostics[p] = PortDiagnostic(p, valid, invalid)
            finally:
                stream.fail(ConnectionClosedError("raw session closed"))


class _SessionTransport:
    """The session borrows the existing decoder and never reopens the physical link."""

    def __init__(
        self,
        receive: Callable[[], Awaitable[Packet]],
        send: Callable[[Packet], Awaitable[None]],
        wire: Wire,
    ) -> None:
        self._receive = receive
        self._send = send
        self._wire = wire
        self._closed = False

    @property
    def is_open(self) -> bool:
        return not self._closed and not self._wire.writer.is_closing()

    async def open(self) -> None:
        if not self.is_open:
            msg = "gateway session has ended"
            raise ConnectionClosedError(msg)

    async def close(self) -> None:
        self._closed = True

    async def read_packet(self, timeout: float | None = None) -> Packet | None:
        await self.open()
        deadline = asyncio.timeout(timeout)
        try:
            async with deadline:
                return await self._receive()
        except TimeoutError:
            if not deadline.expired():
                raise
            return None

    async def write_packet(self, packet: Packet) -> None:
        await self.open()
        await self._send(packet)


class _EndpointTransport:
    """Keep the session and its generation counter, replace the wire on open."""

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[_SessionTransport]],
    ) -> None:
        self._connect = connect
        self._stack = AsyncExitStack()
        self._current: _SessionTransport | None = None

    @property
    def is_open(self) -> bool:
        return self._current is not None and self._current.is_open

    async def open(self) -> None:
        if not self.is_open:
            await self.close()
            self._current = await self._stack.enter_async_context(self._connect())

    async def close(self) -> None:
        self._current = None
        await self._stack.aclose()

    def _connection(self) -> _SessionTransport:
        if self._current is None:
            msg = "no open Normal connection"
            raise ConnectionClosedError(msg)
        return self._current

    async def read_packet(self, timeout: float | None = None) -> Packet | None:
        return await self._connection().read_packet(timeout)

    async def write_packet(self, packet: Packet) -> None:
        await self._connection().write_packet(packet)
