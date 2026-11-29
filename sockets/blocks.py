# encoding: utf-8

import asyncio
import logging
import time

from htnd.HtndThread import HtndThread
from server import htnd_client, sio
BLOCKS_CACHE = []
TASKS = []
# HTND disconnects an RPC client whose notification route backs up, so the stream reader only queues blocks.
BLOCK_QUEUE_SIZE = 1000
# Above this backlog blocks are emitted without getBlock hydration (txCount still comes from transactionIds).
HYDRATE_MAX_BACKLOG = 10
HYDRATE_TIMEOUT = 10  # seconds, one attempt; a failed hydration is emitted header-only
# Overflow drops are counted in the reader and reported at most this often, and whenever the queue drains.
DROP_REPORT_SECONDS = 1.0
# Cleanup (children stopping, both channels closing) gets this long; then the subscription ends anyway and the watchdog restarts it.
CLEANUP_TIMEOUT = 15
# Tasks of ended subscriptions that had not finished cleanup; each new subscription cancels them again.
LINGERING = set()
logger = logging.getLogger(__name__)


def _linger(task):
    LINGERING.add(task)
    task.add_done_callback(LINGERING.discard)


async def config():
    logger.info("Starting block notification subscription")
    if LINGERING:
        loop = asyncio.get_running_loop()
        for task in list(LINGERING):
            if task.get_loop().is_closed():  # its cleanup can never resume; cancelling it would raise here
                LINGERING.discard(task)
                logger.warning("Dropped a task of an earlier block subscription whose event loop is closed")
            elif task.get_loop() is loop:
                logger.warning("A task of an earlier block subscription is still running; cancelling it again")
                task.cancel()

    def render_transactions(transactions):
        rendered_transactions = []
        for transaction in transactions[-20:]:
            transaction_verbose_data = transaction.get("verboseData") or {}
            outputs = transaction.get("outputs") or []
            rendered_transactions.append({
                'txId': transaction_verbose_data.get("transactionId"),
                'outputs': [
                    ((output.get("verboseData") or {}).get("scriptPublicKeyAddress"), output.get("amount"))
                    for output in outputs[-20:]
                ]
            })

        return rendered_transactions

    block_queue = asyncio.Queue(maxsize=BLOCK_QUEUE_SIZE)
    drops = {"n": 0, "first": None, "last": None, "t": float("-inf")}
    in_flight = {"hash": None}
    retired = {"v": False}  # set when cleanup starts: late callbacks and a worker that outlived cancellation do nothing more

    def report_drops(force=False):
        if not drops["n"]:
            return
        now = time.monotonic()
        if not force and now - drops["t"] < DROP_REPORT_SECONDS:
            return
        logger.warning(
            "Block queue full (%s); dropped %s oldest blocks first_hash=%s last_hash=%s",
            BLOCK_QUEUE_SIZE, drops["n"], drops["first"], drops["last"],
        )
        drops.update(n=0, first=None, last=None, t=now)

    async def on_new_block(e):
        if retired["v"]:
            return
        if "notifyBlockAddedResponse" in e:
            logger.info("Block notification subscription acknowledged")
            return

        block_added_notification = e.get("blockAddedNotification")
        if not block_added_notification:
            logger.warning("Received unexpected block notification payload: %s", e)
            return

        if block_queue.full():
            dropped = (block_queue.get_nowait().get("verboseData") or {}).get("hash")
            if not drops["n"]:
                drops["first"] = dropped
            drops["n"] += 1
            drops["last"] = dropped
            report_drops()
        block_queue.put_nowait(block_added_notification.get("block") or {})

    async def process_blocks(hydrate_thread):
        # the channel is closed by config's cleanup, so a failure here ends the task at once
        while not retired["v"]:
            block_info = await block_queue.get()
            in_flight["hash"] = (block_info.get("verboseData") or {}).get("hash")
            # a failure (e.g. emit) ends the worker and so the subscription, as it did before the queue
            await process_block(block_info, hydrate_thread)
            in_flight["hash"] = None  # stays set if the block failed or was cancelled: delivery unknown
            if block_queue.empty():
                report_drops(force=True)  # drops after the last throttled report must not wait for another overflow

    async def process_block(block_info, hydrate_thread):
        header = block_info.get("header") or {}
        verbose_data = block_info.get("verboseData") or {}
        transactions = block_info.get("transactions") or []
        transaction_ids = verbose_data.get("transactionIds") or []
        block_hash = verbose_data.get("hash")

        if not transactions and transaction_ids and block_hash and block_queue.qsize() >= HYDRATE_MAX_BACKLOG:
            logger.info("Skipping hydration for block hash=%s; backlog=%s", block_hash, block_queue.qsize())
        elif not transactions and transaction_ids and block_hash:
            logger.info(
                "Hydrating transactions for block hash=%s using getBlockRequest",
                block_hash,
            )
            try:
                block_response = await hydrate_thread.request(
                    "getBlockRequest",
                    {
                        "hash": block_hash,
                        "includeTransactions": True,
                    },
                    wait_for_response=True,
                    timeout=HYDRATE_TIMEOUT,
                )
                transactions = ((block_response or {}).get("getBlockResponse") or {}).get("block", {}).get("transactions") or []
            except Exception:
                logger.exception("Failed hydrating transactions for block hash=%s", block_hash)

        tx_count = len(transactions) if transactions else len(transaction_ids)
        rendered_transactions = render_transactions(transactions)

        global BLOCKS_CACHE
        emit_info = {
            'block_hash': block_hash,
            'difficulty': verbose_data.get("difficulty"),
            'blueScore': header.get("blueScore", verbose_data.get("blueScore")),
            'timestamp': header.get("timestamp"),
            'txCount': tx_count,
            'txs': rendered_transactions,
        }

        logger.info(
            "Received new block hash=%s blueScore=%s txCount=%s headerOnly=%s",
            emit_info["block_hash"],
            emit_info["blueScore"],
            emit_info["txCount"],
            verbose_data.get("isHeaderOnly"),
        )
        logger.info(
            "Prepared block payload hash=%s rendered_txs=%s",
            emit_info["block_hash"],
            len(rendered_transactions),
        )

        if retired["v"]:
            return  # hydration outlived the subscription's cleanup; a newer subscription may be emitting
        BLOCKS_CACHE.append(emit_info)
        if len(BLOCKS_CACHE) > 10:
            BLOCKS_CACHE.pop(0)

        logger.debug("Block cache size is now %s", len(BLOCKS_CACHE))

        try:
            await sio.emit("new-block", emit_info, room="blocks")
        except Exception:
            logger.exception("Failed emitting new-block for hash=%s", emit_info["block_hash"])
            raise

        logger.info("Emitted new-block event for hash=%s to room=blocks", emit_info["block_hash"])

    # Hydration and the notification stream use the same node; on failure the watchdog reinitializes and restarts.
    htnd = await htnd_client._get_or_initialize_htnd()
    logger.info("Subscribing to notifyBlockAddedRequest on %s:%s", htnd.htnd_host, htnd.htnd_port)
    threads, children = [], []  # whatever was created is cleaned up below, also if creating the rest fails
    primary = None

    def secondary_failure(task):
        if task.cancelled():
            return None
        exc = task.exception()
        return None if exc is primary else exc

    def log_late_failure(task):
        exc = secondary_failure(task)
        if exc:
            logger.error("Block subscription task failed after the subscription ended", exc_info=exc)

    def report_discarded():
        report_drops(force=True)
        pending = []
        while not block_queue.empty():
            pending.append((block_queue.get_nowait().get("verboseData") or {}).get("hash"))
        if pending or in_flight["hash"]:
            logger.warning(
                "Block subscription ended: discarded_pending=%s first_hash=%s last_hash=%s in_flight_hash=%s (delivery unknown)",
                len(pending), pending[0] if pending else None, pending[-1] if pending else None, in_flight["hash"],
            )

    try:
        # config owns both channels, so a child that ends is done at once and the closes below have a deadline
        hydrate_thread = HtndThread(htnd.htnd_host, htnd.htnd_port)
        threads.append(hydrate_thread)
        stream_thread = HtndThread(htnd.htnd_host, htnd.htnd_port)
        threads.append(stream_thread)
        worker = asyncio.create_task(process_blocks(hydrate_thread))
        children.append(worker)
        reader = asyncio.create_task(stream_thread.notify("notifyBlockAddedRequest", None, on_new_block))
        children.append(reader)
        done, _ = await asyncio.wait(children, return_when=asyncio.FIRST_COMPLETED)
        if worker in done:
            await worker  # surfaces the worker's failure to the watchdog
            raise RuntimeError("Block worker ended unexpectedly")
        await reader
    except BaseException as e:
        primary = e
        if isinstance(e, Exception):
            logger.exception("Block notification subscription terminated unexpectedly")
        raise
    finally:
        retired["v"] = True
        for task in children:
            task.cancel()
        cleanup = children + [asyncio.create_task(thread.__aexit__(None, None, None)) for thread in threads]
        failures, stuck, completed = [], [], False
        try:
            # a deadline that does not depend on the tasks honouring cancellation; unlike gather, wait() does not
            # cancel them again if config itself is cancelled again
            if cleanup:
                await asyncio.wait(cleanup, timeout=CLEANUP_TIMEOUT)
            completed = True
        finally:
            report_discarded()  # also on timeout and on a repeated cancellation
            for task in cleanup:
                if task.done():
                    exc = secondary_failure(task)
                    if exc:
                        failures.append(exc)
                        logger.error("Block subscription cleanup failed", exc_info=exc)
                else:
                    stuck.append(task)
                    task.add_done_callback(log_late_failure)
                    _linger(task)
            if stuck:
                logger.error(
                    "Block subscription cleanup %s; %s task(s) still running",
                    "did not finish within %ss" % CLEANUP_TIMEOUT if completed else "was interrupted", len(stuck),
                )
        if primary is None:  # a clean stream end: a cleanup problem is the failure the watchdog sees
            if failures:
                raise failures[0]
            if stuck:
                raise RuntimeError("Block subscription cleanup timed out")


@sio.on("last-blocks")
async def get_last_blocks(sid, msg):
    logger.info("Socket %s requested last-blocks; cache_size=%s", sid, len(BLOCKS_CACHE))
    await sio.emit("last-blocks", BLOCKS_CACHE, to=sid)
