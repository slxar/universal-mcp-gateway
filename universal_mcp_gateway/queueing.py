"""Bounded FIFO scheduling for calls to an upstream MCP server.

The queue is deliberately process-local.  A slot is held for the complete
call, so ``max_in_flight=1`` gives an exclusive, serialized upstream session.
"""

from __future__ import annotations

import asyncio
import inspect
from collections import deque
from dataclasses import dataclass
from typing import Awaitable, Callable, Deque, Generic, TypeVar


T = TypeVar("T")


class QueueFullError(RuntimeError):
    """Raised when no in-flight or queued slot is available."""

    def __init__(self, server_id: str | None, max_queue_size: int) -> None:
        label = f" for server {server_id!r}" if server_id else ""
        super().__init__(f"call queue{label} is full (limit {max_queue_size})")
        self.server_id = server_id
        self.max_queue_size = max_queue_size


class QueueClosedError(RuntimeError):
    """Raised when a call is submitted after the queue has been closed."""

    def __init__(self, server_id: str | None) -> None:
        label = f" for server {server_id!r}" if server_id else ""
        super().__init__(f"call queue{label} is closed")
        self.server_id = server_id


class CallTimeoutError(TimeoutError):
    """Raised when a call misses its end-to-end deadline."""

    def __init__(self, server_id: str | None, timeout: float) -> None:
        label = f" for server {server_id!r}" if server_id else ""
        super().__init__(f"call{label} exceeded its {timeout:g}s deadline")
        self.server_id = server_id
        self.timeout = timeout


@dataclass(frozen=True)
class QueueStats:
    """A snapshot of scheduler state suitable for status endpoints."""

    in_flight: int
    queued: int
    max_in_flight: int
    max_queue_size: int
    closed: bool


Operation = Callable[[], Awaitable[T]]


class ServerQueue(Generic[T]):
    """Run async calls with bounded FIFO admission and bounded concurrency.

    ``max_queue_size`` counts waiting calls, not calls currently running.  A
    queue full error is raised synchronously from ``submit`` before the call
    operation is invoked.  Cancelling a waiting or running submit removes it
    from the scheduler and (for a running call) cancels the operation.
    """

    def __init__(
        self,
        server_id: str | None = None,
        *,
        max_in_flight: int = 1,
        max_queue_size: int = 32,
    ) -> None:
        if type(max_in_flight) is not int or max_in_flight < 1:
            raise ValueError("max_in_flight must be a positive integer")
        if type(max_queue_size) is not int or max_queue_size < 0:
            raise ValueError("max_queue_size must be a non-negative integer")
        self.server_id = server_id
        self.max_in_flight = max_in_flight
        self.max_queue_size = max_queue_size
        self._in_flight = 0
        self._waiters: Deque[asyncio.Future[None]] = deque()
        self._closed = False

    async def submit(self, operation: Operation[T], *, timeout: float | None = None) -> T:
        """Admit and execute ``operation`` under an optional end-to-end timeout."""

        if not callable(operation):
            raise TypeError("operation must be callable")
        if timeout is not None and timeout < 0:
            raise ValueError("timeout must be non-negative")

        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + timeout
        await self._wait_until(self._acquire(), deadline, timeout)
        try:
            try:
                awaitable = operation()
            except BaseException:
                raise
            if not inspect.isawaitable(awaitable):
                raise TypeError("operation must return an awaitable")
            return await self._wait_until(awaitable, deadline, timeout)
        finally:
            self._release()

    def close(self) -> None:
        """Reject new and queued calls while allowing in-flight calls to finish."""

        if self._closed:
            return
        self._closed = True
        error = QueueClosedError(self.server_id)
        while self._waiters:
            waiter = self._waiters.popleft()
            if not waiter.done():
                waiter.set_exception(error)

    def stats(self) -> QueueStats:
        """Return current in-flight, queued, and configured limits."""

        return QueueStats(
            in_flight=self._in_flight,
            queued=len(self._waiters),
            max_in_flight=self.max_in_flight,
            max_queue_size=self.max_queue_size,
            closed=self._closed,
        )

    @property
    def closed(self) -> bool:
        return self._closed

    async def _wait_until(
        self,
        awaitable: Awaitable[T],
        deadline: float | None,
        timeout: float | None,
    ) -> T:
        if deadline is None:
            return await awaitable
        task = asyncio.ensure_future(awaitable)
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise CallTimeoutError(self.server_id, timeout or 0)
        try:
            done, _ = await asyncio.wait({task}, timeout=remaining)
        except asyncio.CancelledError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise
        if not done:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise CallTimeoutError(self.server_id, timeout or 0)
        return task.result()

    async def _acquire(self) -> None:
        if self._closed:
            raise QueueClosedError(self.server_id)
        if self._in_flight < self.max_in_flight and not self._waiters:
            self._in_flight += 1
            return
        if len(self._waiters) >= self.max_queue_size:
            raise QueueFullError(self.server_id, self.max_queue_size)

        waiter = asyncio.get_running_loop().create_future()
        self._waiters.append(waiter)
        try:
            await waiter
        except asyncio.CancelledError:
            # A promotion can race with cancellation.  If this waiter already
            # received a result, return its slot to the next FIFO waiter.
            if waiter.done() and not waiter.cancelled() and waiter.exception() is None:
                self._in_flight -= 1
                self._promote_waiters()
            else:
                self._discard_waiter(waiter)
            raise
        except BaseException:
            self._discard_waiter(waiter)
            raise

    def _release(self) -> None:
        self._in_flight -= 1
        self._promote_waiters()

    def _promote_waiters(self) -> None:
        while self._waiters and self._in_flight < self.max_in_flight:
            waiter = self._waiters.popleft()
            if waiter.cancelled():
                continue
            if self._closed:
                waiter.set_exception(QueueClosedError(self.server_id))
                continue
            self._in_flight += 1
            waiter.set_result(None)

    def _discard_waiter(self, waiter: asyncio.Future[None]) -> None:
        try:
            self._waiters.remove(waiter)
        except ValueError:
            pass


# Keep the descriptive name available to callers that prefer it.
BoundedCallQueue = ServerQueue


__all__ = [
    "BoundedCallQueue",
    "CallTimeoutError",
    "QueueClosedError",
    "QueueFullError",
    "QueueStats",
    "ServerQueue",
]
