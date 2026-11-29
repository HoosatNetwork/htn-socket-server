# encoding: utf-8
# Self-contained check (no node, no grpc): python3 -B -m unittest tests/test_block_queue.py
import asyncio
import importlib.util
import logging
import os
import re
import sys
import threading
import time
import types
import unittest

HYDRATE_DELAY = 0.05
BURST = 1500


class FakeHtndThread(object):
    instances = []  # [hydration channel, notification channel], in config's creation order
    close_delay = 0.05
    close_error = None  # raised by the hydration channel's __aexit__ after the delay
    suppress_cancel = False  # a blocked hydration that ignores cancellation and returns later
    fail_on_instance = None  # index of the channel whose construction fails
    close_gate = None  # asyncio event: __aexit__ waits for it, like a channel close that hangs
    gate = started = None  # asyncio events: request() announces itself, then waits for the gate

    def __init__(self, host, port):
        self.host = host
        self.hydrated = []
        self.closed = False
        if len(FakeHtndThread.instances) == FakeHtndThread.fail_on_instance:
            raise OSError("cannot create channel")
        FakeHtndThread.instances.append(self)

    async def __aenter__(self):  # earlier revisions used the channel as a context manager
        return self

    async def notify(self, command, params, callback):
        assert command == "notifyBlockAddedRequest"
        await server.htnd_client.htnd.notify(command, params, callback)  # the scripted stream

    async def __aexit__(self, *exc):
        await asyncio.sleep(FakeHtndThread.close_delay)  # a slow channel close
        if FakeHtndThread.close_gate:
            await FakeHtndThread.close_gate.wait()  # a hanging close
        self.closed = True
        if FakeHtndThread.close_error and self is FakeHtndThread.instances[0]:
            raise FakeHtndThread.close_error

    async def request(self, command, params=None, wait_for_response=False, timeout=10):
        assert command == "getBlockRequest" and wait_for_response and timeout == blocks.HYDRATE_TIMEOUT
        self.hydrated.append(params["hash"])
        if FakeHtndThread.gate:
            FakeHtndThread.started.set()
            try:
                await FakeHtndThread.gate.wait()
            except asyncio.CancelledError:
                if not FakeHtndThread.suppress_cancel:
                    raise
                await asyncio.sleep(blocks.CLEANUP_TIMEOUT * 2)  # returns after config gave up waiting
        await asyncio.sleep(HYDRATE_DELAY)  # a slow node
        return {"getBlockResponse": {"block": {"transactions": [{"verboseData": {"transactionId": "tx"}}]}}}


class FakeSio(object):
    emit_delay = 0
    emit_error = None

    def __init__(self):
        self.emitted = []

    def on(self, _event):
        return lambda f: f

    async def emit(self, event, data, room=None, to=None):
        if self.emit_delay:
            await asyncio.sleep(self.emit_delay)
        if self.emit_error:
            raise self.emit_error
        self.emitted.append(data)


class FakeHtnd(object):
    htnd_host, htnd_port = "fake", "0"

    def __init__(self, script):
        self.script = script
        self.callback_times = []
        self.cancelled = False
        self.cancel_error = None  # raised instead of CancelledError, like a failing reader channel close

    async def notify(self, command, params, callback):
        try:
            await self.script(self, callback)
        except asyncio.CancelledError:
            self.cancelled = True
            if self.cancel_error:
                raise self.cancel_error
            raise

    async def send(self, callback, block):
        t0 = time.perf_counter()
        await callback({"blockAddedNotification": {"block": block}})
        self.callback_times.append(time.perf_counter() - t0)


class FakeMultiClient(object):
    htnd = None

    async def _get_or_initialize_htnd(self):
        return self.htnd


sio = FakeSio()
server = types.ModuleType("server")
server.sio, server.htnd_client = sio, FakeMultiClient()
htnd_pkg, htnd_thread = types.ModuleType("htnd"), types.ModuleType("htnd.HtndThread")
htnd_thread.HtndThread = FakeHtndThread
sys.modules.update({"server": server, "htnd": htnd_pkg, "htnd.HtndThread": htnd_thread})

_path = os.path.join(os.path.dirname(__file__), "..", "sockets", "blocks.py")
_spec = importlib.util.spec_from_file_location("sockets_blocks", _path)
blocks = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(blocks)


class Recorder(logging.Handler):
    """Collects records; with a `gate` every record waits for it like a stuck log sink would."""

    def __init__(self, gate=None, level=logging.WARNING):
        super().__init__(level)
        self.gate, self.records, self.cond = gate, [], threading.Condition()

    def emit(self, record):
        if self.gate:
            self.gate.wait(10)
        with self.cond:
            self.records.append(record)
            self.cond.notify_all()

    @property
    def messages(self):
        return [r.getMessage() for r in list(self.records)]

    def dropped_total(self):
        return sum(int(n) for m in self.messages for n in re.findall(r"dropped (\d+) oldest", m))

    async def wait_for(self, predicate, timeout=10):
        """Waits for `predicate(self)`, woken by each record; False after `timeout`."""
        def wait():
            with self.cond:
                return self.cond.wait_for(lambda: predicate(self), timeout)
        return await asyncio.to_thread(wait)


def header_only(i, with_txs=False):
    block = {"header": {"blueScore": str(i)}, "verboseData": {"hash": "h%d" % i, "transactionIds": ["tx"]}}
    if with_txs:
        block["transactions"] = [{"verboseData": {"transactionId": "tx"}}]
    return block


class BlockQueueTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        sio.emitted, sio.emit_delay, sio.emit_error = [], 0, None
        FakeHtndThread.instances, FakeHtndThread.suppress_cancel, FakeHtndThread.fail_on_instance = [], False, None
        FakeHtndThread.close_error = FakeHtndThread.close_gate = FakeHtndThread.gate = FakeHtndThread.started = None
        old_timeout = blocks.CLEANUP_TIMEOUT
        self.addCleanup(setattr, blocks, "CLEANUP_TIMEOUT", old_timeout)
        self.rec = Recorder()
        blocks.logger.addHandler(self.rec)
        self.addCleanup(blocks.logger.removeHandler, self.rec)

    async def run_config(self, script):
        server.htnd_client.htnd = FakeHtnd(script)
        await asyncio.wait_for(blocks.config(), 10)
        return server.htnd_client.htnd

    async def burst(self, htnd, callback):
        await callback({"notifyBlockAddedResponse": {}})
        for i in range(BURST):
            await htnd.send(callback, header_only(i))
        deadline = time.monotonic() + 10
        while len(sio.emitted) < blocks.BLOCK_QUEUE_SIZE and time.monotonic() < deadline:
            await asyncio.sleep(0.01)

    def cleanup_failures(self):
        return [r for r in self.rec.records if r.getMessage() == "Block subscription cleanup failed"]

    async def test_burst_keeps_newest_in_order(self):
        htnd = await self.run_config(self.burst)  # no extra yield: cleanup must be complete on return

        times = htnd.callback_times
        thread = FakeHtndThread.instances[0]
        print("\ncallbacks=%d max_callback_ms=%.3f dropped=%d emitted=%d hydrated=%d channels=%d closed=%s" % (
            len(times), max(times) * 1000, self.rec.dropped_total(), len(sio.emitted), len(thread.hydrated),
            len(FakeHtndThread.instances), thread.closed))  # diagnostic only: timing is not asserted

        first = BURST - blocks.BLOCK_QUEUE_SIZE
        self.assertEqual(len(times), BURST)
        self.assertEqual([b["block_hash"] for b in sio.emitted], ["h%d" % i for i in range(first, BURST)])  # newest kept, in order
        self.assertEqual(self.rec.dropped_total(), first)  # every drop is counted in a log line
        self.assertEqual(set(thread.hydrated), {"h%d" % i for i in range(BURST - blocks.HYDRATE_MAX_BACKLOG, BURST)})
        self.assertEqual(sio.emitted[-1]["txs"][0]["txId"], "tx")
        self.assertEqual(sio.emitted[0]["txs"], [])  # backlog: header + txCount only
        self.assertEqual(sio.emitted[0]["txCount"], 1)
        self.assertEqual(len(FakeHtndThread.instances), 2)  # one reused hydration channel next to the stream's
        self.assertEqual(thread.host, htnd.htnd_host)  # hydration uses the node that serves the notifications
        self.assertTrue(all(t.closed for t in FakeHtndThread.instances))  # closed before config() returned
        self.assertFalse(any("Block subscription ended" in m for m in self.rec.messages))  # nothing left over
        self.assertEqual(self.cleanup_failures(), [])  # cancelling the children is not a failure

    async def test_callbacks_do_not_wait_for_blocked_hydration(self):
        FakeHtndThread.gate, FakeHtndThread.started = asyncio.Event(), asyncio.Event()

        async def script(htnd, callback):
            await htnd.send(callback, header_only(0))
            await asyncio.wait_for(FakeHtndThread.started.wait(), 5)  # the worker is inside a blocked getBlock
            for i in range(1, 50):
                await htnd.send(callback, header_only(i))  # a callback awaiting hydration would never return
            FakeHtndThread.gate.set()
            while len(sio.emitted) < 50:
                await asyncio.sleep(0.01)

        await self.run_config(script)  # the outer timeout is the deadlock detector
        self.assertEqual([b["block_hash"] for b in sio.emitted], ["h%d" % i for i in range(50)])

    async def test_drops_reported_after_drain_without_further_overflow(self):
        first = BURST - blocks.BLOCK_QUEUE_SIZE

        async def burst_then_idle(htnd, callback):
            await self.burst(htnd, callback)
            # the stream stays open and nothing overflows again: the pending count must still be reported
            self.assertTrue(await self.rec.wait_for(lambda rec: rec.dropped_total() == first))

        await self.run_config(burst_then_idle)
        self.assertEqual(self.rec.dropped_total(), first)

    async def test_stream_end_reports_discarded_and_in_flight(self):
        sio.emit_delay = 0.05  # worker is inside emit when the stream ends

        async def three_then_eof(htnd, callback):
            for i in range(3):
                await htnd.send(callback, header_only(i, with_txs=True))

        await self.run_config(three_then_eof)
        ended = [m for m in self.rec.messages if "Block subscription ended" in m]
        self.assertEqual(len(ended), 1)
        self.assertIn("discarded_pending=2 first_hash=h1 last_hash=h2 in_flight_hash=h0", ended[0])
        self.assertTrue(FakeHtndThread.instances[0].closed)

    async def test_stream_error_waits_for_channel_close(self):
        async def fail(htnd, callback):
            await htnd.send(callback, header_only(0, with_txs=True))
            raise RuntimeError("stream broke")

        with self.assertRaises(RuntimeError):
            await self.run_config(fail)
        self.assertTrue(FakeHtndThread.instances[0].closed)

    async def test_failed_channel_close_after_clean_eof_is_raised(self):
        error = FakeHtndThread.close_error = OSError("close failed")

        async def one_then_eof(htnd, callback):
            await htnd.send(callback, header_only(0, with_txs=True))

        with self.assertRaises(OSError) as raised:  # no primary failure: the close error is what the watchdog sees
            await self.run_config(one_then_eof)
        self.assertIs(raised.exception, error)
        failures = self.cleanup_failures()
        self.assertEqual(len(failures), 1)
        self.assertIs(failures[0].exc_info[1], error)
        self.assertTrue(FakeHtndThread.instances[0].closed)

    async def test_primary_failure_stays_the_raised_one_when_close_also_fails(self):
        error = FakeHtndThread.close_error = OSError("close failed")

        async def fail(htnd, callback):
            await htnd.send(callback, header_only(0, with_txs=True))
            raise RuntimeError("stream broke")

        with self.assertRaises(RuntimeError):
            await self.run_config(fail)
        self.assertEqual([r.exc_info[1] for r in self.cleanup_failures()], [error])

    async def test_failed_reader_close_is_logged_and_worker_still_stopped(self):
        primary = sio.emit_error = ConnectionError("emit failed")  # the worker fails first
        error = OSError("reader close failed")

        async def one_then_stay_open(htnd, callback):
            htnd.cancel_error = error
            await htnd.send(callback, header_only(0, with_txs=True))
            await asyncio.Event().wait()

        with self.assertRaises(ConnectionError) as raised:
            await self.run_config(one_then_stay_open)
        self.assertIs(raised.exception, primary)  # primary, not the cleanup error
        self.assertEqual([r.exc_info[1] for r in self.cleanup_failures()], [error])
        self.assertTrue(server.htnd_client.htnd.cancelled)

    def ended(self):
        return [m for m in self.rec.messages if "Block subscription ended" in m]

    async def test_emit_failure_ends_subscription_and_stops_reader(self):
        error = sio.emit_error = ConnectionError("emit failed")

        async def one_then_stay_open(htnd, callback):
            await htnd.send(callback, header_only(0, with_txs=True))
            await asyncio.Event().wait()  # the stream stays open: only the worker can end the subscription

        with self.assertRaises(ConnectionError) as raised:
            await self.run_config(one_then_stay_open)
        self.assertIs(raised.exception, error)
        self.assertTrue(server.htnd_client.htnd.cancelled)
        self.assertEqual(len(self.ended()), 1)
        self.assertIn("in_flight_hash=h0", self.ended()[0])

    async def test_hung_channel_close_is_bounded_and_still_reports(self):
        blocks.CLEANUP_TIMEOUT = 0.2
        sio.emit_delay = 10  # the worker is inside emit when the stream ends
        FakeHtndThread.close_gate = asyncio.Event()  # never set: the channel close hangs

        async def three_then_eof(htnd, callback):
            for i in range(3):
                await htnd.send(callback, header_only(i, with_txs=True))

        with self.assertRaises(RuntimeError) as raised:
            await self.run_config(three_then_eof)  # the outer 10 s timeout is the hang detector
        self.assertEqual(str(raised.exception), "Block subscription cleanup timed out")
        self.assertEqual(len(self.ended()), 1)
        self.assertIn("discarded_pending=2 first_hash=h1 last_hash=h2 in_flight_hash=h0", self.ended()[0])
        self.assertTrue(any("did not finish within 0.2s; 2 task(s) still running" in m for m in self.rec.messages))
        self.assertFalse(any(t.closed for t in FakeHtndThread.instances))
        self.assertEqual(len(blocks.LINGERING), 2)  # both closes, owned for the next subscription to cancel

    async def test_repeated_cancellation_still_reports(self):
        sio.emit_delay = 10
        FakeHtndThread.close_gate = asyncio.Event()

        async def three_then_stay_open(htnd, callback):
            for i in range(3):
                await htnd.send(callback, header_only(i, with_txs=True))
            await asyncio.Event().wait()

        server.htnd_client.htnd = htnd = FakeHtnd(three_then_stay_open)
        task = asyncio.create_task(blocks.config())
        while len(htnd.callback_times) < 3:
            await asyncio.sleep(0.01)
        task.cancel()  # e.g. application shutdown
        while not htnd.cancelled:  # config is now waiting for the children in its cleanup
            await asyncio.sleep(0.01)
        task.cancel()  # a second cancellation interrupts that wait
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
        self.assertEqual(len(self.ended()), 1)
        self.assertIn("discarded_pending=2 first_hash=h1 last_hash=h2 in_flight_hash=h0", self.ended()[0])
        self.assertTrue(any("cleanup was interrupted; 2 task(s) still running" in m for m in self.rec.messages))
        self.assertEqual(len(blocks.LINGERING), 2)

    async def test_both_children_failed_before_config_resumed(self):
        sio.emit_error = ConnectionError("emit failed")  # the worker fails on the block without awaiting
        reader_error = RuntimeError("stream broke")

        async def one_then_fail(htnd, callback):
            await htnd.send(callback, header_only(0, with_txs=True))
            raise reader_error  # the reader fails in the same loop iteration as the worker

        with self.assertRaises(ConnectionError):  # the worker's failure is the primary one
            await self.run_config(one_then_fail)
        self.assertEqual([r.exc_info[1] for r in self.cleanup_failures()], [reader_error])

    async def test_worker_failure_with_hung_close_and_open_stream_is_bounded(self):
        blocks.CLEANUP_TIMEOUT = 0.2
        error = sio.emit_error = ConnectionError("emit failed")
        FakeHtndThread.close_gate = asyncio.Event()

        async def two_then_stay_open(htnd, callback):
            await htnd.send(callback, header_only(0, with_txs=True))
            await htnd.send(callback, header_only(1, with_txs=True))
            await asyncio.Event().wait()

        with self.assertRaises(ConnectionError) as raised:  # the close starts only in config's bounded cleanup
            await self.run_config(two_then_stay_open)
        self.assertIs(raised.exception, error)
        self.assertTrue(server.htnd_client.htnd.cancelled)
        self.assertIn("discarded_pending=1 first_hash=h1 last_hash=h1 in_flight_hash=h0", self.ended()[0])

    async def test_hydration_that_outlives_cleanup_emits_nothing(self):
        blocks.CLEANUP_TIMEOUT = 0.1
        FakeHtndThread.gate, FakeHtndThread.started = asyncio.Event(), asyncio.Event()
        FakeHtndThread.suppress_cancel = True

        async def one_then_eof(htnd, callback):
            await htnd.send(callback, header_only(0))  # header-only: the worker hydrates it
            await FakeHtndThread.started.wait()

        with self.assertRaises(RuntimeError):  # clean end, but the worker did not stop in time
            await self.run_config(one_then_eof)
        worker = list(blocks.LINGERING)
        self.assertEqual(len(worker), 1)
        await asyncio.wait_for(asyncio.gather(*worker), 5)  # it returns from hydration, then stops
        self.assertEqual(sio.emitted, [])  # the retired worker did not emit or loop for more blocks

    async def test_next_subscription_cancels_lingering_tasks(self):
        blocks.CLEANUP_TIMEOUT = 0.1
        FakeHtndThread.close_gate = asyncio.Event()

        async def eof(htnd, callback):
            return

        with self.assertRaises(RuntimeError):
            await self.run_config(eof)
        lingering = list(blocks.LINGERING)
        self.assertEqual(len(lingering), 2)
        FakeHtndThread.close_gate = None
        await self.run_config(eof)  # a cancellable close: the second subscription ends cleanly
        await asyncio.wait(lingering, timeout=5)
        self.assertTrue(all(t.cancelled() for t in lingering))
        self.assertEqual(blocks.LINGERING, set())

    async def test_failed_second_channel_closes_the_first(self):
        FakeHtndThread.fail_on_instance = 1

        async def never(htnd, callback):
            await asyncio.Event().wait()

        with self.assertRaises(OSError):
            await self.run_config(never)
        self.assertEqual(len(FakeHtndThread.instances), 1)
        self.assertTrue(FakeHtndThread.instances[0].closed)


class LoopReplacementTest(unittest.TestCase):
    def test_tasks_of_a_closed_loop_do_not_block_the_next_subscription(self):
        sio.emitted, sio.emit_delay, sio.emit_error = [], 0, None
        FakeHtndThread.instances, FakeHtndThread.suppress_cancel, FakeHtndThread.fail_on_instance = [], False, None
        FakeHtndThread.close_error = FakeHtndThread.gate = FakeHtndThread.started = None
        old_timeout, blocks.CLEANUP_TIMEOUT = blocks.CLEANUP_TIMEOUT, 0.1
        self.addCleanup(setattr, blocks, "CLEANUP_TIMEOUT", old_timeout)
        self.addCleanup(setattr, FakeHtndThread, "close_gate", None)

        async def eof(htnd, callback):
            return

        async def first():
            FakeHtndThread.close_gate = asyncio.Event()  # both closes hang
            server.htnd_client.htnd = FakeHtnd(eof)
            with self.assertRaises(RuntimeError):
                await blocks.config()

        old_loop = asyncio.new_event_loop()
        old_loop.run_until_complete(first())
        old_loop.close()  # e.g. an application restart in the same process
        self.assertEqual(len(blocks.LINGERING), 2)

        async def second():
            FakeHtndThread.close_gate = None
            server.htnd_client.htnd = FakeHtnd(eof)
            await blocks.config()  # a clean subscription despite the stale tasks

        asyncio.run(second())
        self.assertEqual(blocks.LINGERING, set())


if __name__ == "__main__":
    unittest.main()
