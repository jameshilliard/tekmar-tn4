"""Exceptions raised by tekmar_tn4."""


class TekmarError(Exception):
    """Base class for tekmar_tn4 errors."""


class ProtocolError(TekmarError):
    """Raised when a packet or message violates the tekmar protocol."""


class SubscriptionConflictError(ProtocolError):
    """A stream change could interrupt a cooperating Normal client."""


class StockFirmwareError(ProtocolError):
    """A stock-style NullMethod and a valid tHA version identified the application."""


class FirmwareImageUnavailableError(ProtocolError):
    """The installation has no bundled flash image."""


class PeerFirmwareError(ProtocolError):
    """Another updater installed a build different from this client's bundle."""


class UnknownFirmwareError(ProtocolError):
    """The installed image cannot authorize programming any supported target."""


class TransportError(TekmarError):
    """Raised when a transport cannot read or write data."""


class ReportOverflowError(TekmarError):
    """A report subscriber fell behind. Refresh state before resubscribing."""


class ConnectionClosedError(TransportError):
    """Raised when the remote endpoint closes the connection."""


class UpdateInProgressError(ConnectionClosedError):
    """A different client owns the shared UART until the update ends."""


class InventoryDrainTimeoutError(TimeoutError):
    """An abandoned inventory has no terminator; reconnect before starting another."""

    def __init__(self) -> None:
        super().__init__(
            "Timed out draining the previous inventory; reconnect to retry",
        )


class UnknownServiceError(ProtocolError):
    """Raised when a tRPC service name is unknown."""


class UnknownMethodError(ProtocolError):
    """Raised when a tRPC method name is unknown."""


class UnknownFieldError(ProtocolError):
    """Raised when a field does not belong to a known tRPC method."""
