import asyncio
import unittest

from universal_mcp_gateway.queueing import (
    CallTimeoutError,
    QueueClosedError,
    QueueFullError,
    ServerQueue,
)


class ServerQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_invalid_limits(self):
        for value in (0, -1, True, 1.5):
            with self.subTest(max_in_flight=value), self.assertRaises(ValueError):
                ServerQueue(max_in_flight=value)
        for value in (-1, False, 1.5):
            with self.subTest(max_queue_size=value), self.assertRaises(ValueError):
                ServerQueue(max_queue_size=value)

    async def test_exclusive_queue_runs_calls_in_fifo_order(self):
        queue = ServerQueue(server_id="exclusive", max_in_flight=1, max_queue_size=4)
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        events: list[str] = []

        async def first():
            events.append("start:1")
            first_started.set()
            await release_first.wait()
            events.append("done:1")
            return 1

        async def call(number: int):
            events.append(f"start:{number}")
            events.append(f"done:{number}")
            return number

        running = asyncio.create_task(queue.submit(first))
        await first_started.wait()
        queued = [asyncio.create_task(queue.submit(lambda n=n: call(n))) for n in (2, 3)]
        await asyncio.sleep(0)
        self.assertEqual(queue.stats().in_flight, 1)
        self.assertEqual(queue.stats().queued, 2)

        release_first.set()
        self.assertEqual(await running, 1)
        self.assertEqual(await asyncio.gather(*queued), [2, 3])
        self.assertEqual(events, ["start:1", "done:1", "start:2", "done:2", "start:3", "done:3"])

    async def test_max_in_flight_allows_parallel_calls_but_preserves_fifo_admission(self):
        queue = ServerQueue(max_in_flight=2, max_queue_size=2)
        release = asyncio.Event()
        started: list[int] = []

        async def call(number: int):
            started.append(number)
            await release.wait()
            return number

        calls = [asyncio.create_task(queue.submit(lambda n=n: call(n))) for n in (1, 2, 3, 4)]
        await asyncio.sleep(0)
        self.assertEqual(started, [1, 2])
        self.assertEqual(queue.stats().queued, 2)
        release.set()
        self.assertEqual(await asyncio.gather(*calls), [1, 2, 3, 4])
        self.assertEqual(started, [1, 2, 3, 4])

    async def test_full_queue_fails_fast(self):
        queue = ServerQueue(max_in_flight=1, max_queue_size=1)
        release = asyncio.Event()

        async def blocked():
            await release.wait()

        running = asyncio.create_task(queue.submit(blocked))
        await asyncio.sleep(0)
        waiting = asyncio.create_task(queue.submit(lambda: asyncio.sleep(0)))
        await asyncio.sleep(0)
        with self.assertRaises(QueueFullError):
            await queue.submit(lambda: asyncio.sleep(0))
        release.set()
        await running
        await waiting

    async def test_cancelled_waiter_is_removed_and_does_not_consume_a_slot(self):
        queue = ServerQueue(max_in_flight=1, max_queue_size=2)
        release = asyncio.Event()
        started: list[int] = []

        async def blocked():
            started.append(1)
            await release.wait()

        async def next_call():
            started.append(3)
            return 3

        running = asyncio.create_task(queue.submit(blocked))
        await asyncio.sleep(0)
        cancelled = asyncio.create_task(queue.submit(lambda: asyncio.sleep(0)))
        await asyncio.sleep(0)
        cancelled.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await cancelled
        self.assertEqual(queue.stats().queued, 0)

        third = asyncio.create_task(queue.submit(next_call))
        await asyncio.sleep(0)
        release.set()
        await running
        self.assertEqual(await third, 3)
        self.assertEqual(started, [1, 3])

    async def test_queued_deadline_raises_and_removes_waiter(self):
        queue = ServerQueue(max_in_flight=1, max_queue_size=1)
        release = asyncio.Event()

        async def blocked():
            await release.wait()

        running = asyncio.create_task(queue.submit(blocked))
        await asyncio.sleep(0)
        with self.assertRaises(CallTimeoutError):
            await queue.submit(lambda: asyncio.sleep(0), timeout=0.01)
        self.assertEqual(queue.stats().queued, 0)
        release.set()
        await running

    async def test_running_deadline_cancels_operation(self):
        queue = ServerQueue(max_in_flight=1)
        cancelled = asyncio.Event()

        async def never_finishes():
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        with self.assertRaises(CallTimeoutError):
            await queue.submit(never_finishes, timeout=0.01)
        self.assertTrue(cancelled.is_set())
        self.assertEqual(queue.stats().in_flight, 0)

    async def test_cancelling_running_call_cancels_operation_and_releases_slot(self):
        queue = ServerQueue(max_in_flight=1)
        cancelled = asyncio.Event()

        async def never_finishes():
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        task = asyncio.create_task(queue.submit(never_finishes))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(cancelled.is_set())
        self.assertEqual(queue.stats().in_flight, 0)

    async def test_close_rejects_waiters_and_new_calls(self):
        queue = ServerQueue(max_in_flight=1, max_queue_size=1)
        release = asyncio.Event()

        async def blocked():
            await release.wait()

        running = asyncio.create_task(queue.submit(blocked))
        await asyncio.sleep(0)
        waiting = asyncio.create_task(queue.submit(lambda: asyncio.sleep(0)))
        await asyncio.sleep(0)
        queue.close()
        with self.assertRaises(QueueClosedError):
            await waiting
        with self.assertRaises(QueueClosedError):
            await queue.submit(lambda: asyncio.sleep(0))
        release.set()
        await running

    async def test_operation_errors_release_slot(self):
        queue = ServerQueue(max_in_flight=1)
        calls = 0

        async def fails():
            raise RuntimeError("upstream failed")

        async def succeeds():
            nonlocal calls
            calls += 1
            return "ok"

        with self.assertRaisesRegex(RuntimeError, "upstream failed"):
            await queue.submit(fails)
        self.assertEqual(await queue.submit(succeeds), "ok")
        self.assertEqual(calls, 1)
        self.assertEqual(queue.stats().in_flight, 0)


if __name__ == "__main__":
    unittest.main()
