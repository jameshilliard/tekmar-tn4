"""Reconcile a gateway directory without polling devices on the field bus."""

from __future__ import annotations

import asyncio
from contextlib import aclosing, asynccontextmanager
from typing import TYPE_CHECKING

from .exceptions import ReportOverflowError
from .protocol.trpc import TrpcService

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Callable

    from .protocol.trpc import TrpcPacket
    from .session import ReportSubscription, TekmarTn4Session

_IDLE_CHECK_SECONDS = 60
_RETRY_SECONDS = 1
_INTERRUPTED_WATCH = (ReportOverflowError, TimeoutError)


def next_generation(value: int) -> int:
    """Directory sequence numbers wrap, unlike diagnostic totals."""
    return (value + 1) & 0xFFFFFFFF


async def checkpoints(reports: ReportSubscription) -> AsyncIterator[TrpcPacket | None]:
    """None requests a generation check; EOF ends the stream."""
    while True:
        deadline = asyncio.timeout(_IDLE_CHECK_SECONDS)
        try:
            async with deadline:
                event = await reports.next_event()
        except TimeoutError:
            if not deadline.expired():
                raise
            yield None
        else:
            if event is None:
                return
            yield event[0]


@asynccontextmanager
async def watch_directory[T](
    session: TekmarTn4Session,
    method: int,
    follow: Callable[[ReportSubscription], AsyncGenerator[T]],
) -> AsyncIterator[AsyncIterator[T]]:
    def subscribe() -> ReportSubscription:
        return session.reports(
            predicate=lambda p: (
                p.service is TrpcService.REPORT and p.method_id == method
            ),
        )

    async def updates(first: ReportSubscription) -> AsyncGenerator[T]:
        reports = first
        while True:
            async with reports, aclosing(follow(reports)) as stream:
                try:
                    async for value in stream:
                        yield value
                except _INTERRUPTED_WATCH:
                    pass  # A new subscription and snapshot cover the lost interval.
                else:
                    return
            await asyncio.sleep(_RETRY_SECONDS)
            reports = subscribe()

    # Register on context entry, even before the caller starts consuming.
    async with subscribe() as first, aclosing(updates(first)) as stream:
        yield stream
