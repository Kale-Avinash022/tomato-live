"""Realtime fan-out.

Writers PUBLISH to Redis channel `evt:order:<id>`. One listener task per process PSUBSCRIBEs to
`evt:order:*` and hands messages to in-process asyncio queues (one per open SSE connection).
So N SSE clients cost 1 Redis connection per process, and it works across multiple instances.
"""
import asyncio
import json
import logging
from collections import defaultdict

from ..infra import infra

log = logging.getLogger("tomato.events")


class Hub:
    def __init__(self) -> None:
        self.subs: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self.task: asyncio.Task | None = None

    def subscribe(self, order_id: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        self.subs[order_id].add(q)
        return q

    def unsubscribe(self, order_id: str, q: asyncio.Queue) -> None:
        s = self.subs.get(order_id)
        if s:
            s.discard(q)
            if not s:
                self.subs.pop(order_id, None)

    def _dispatch(self, order_id: str, payload: dict) -> None:
        for q in list(self.subs.get(order_id, ())):
            if q.full():  # slow consumer: drop the oldest, the newest state matters most
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            q.put_nowait(payload)

    async def run(self) -> None:
        prefix = "evt:order:"
        while True:
            try:
                ps = infra.redis.pubsub()
                await ps.psubscribe(prefix + "*")
                async for msg in ps.listen():
                    if msg.get("type") != "pmessage":
                        continue
                    channel = msg["channel"]
                    try:
                        self._dispatch(channel[len(prefix):], json.loads(msg["data"]))
                    except Exception:
                        log.exception("bad event")
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("event hub disconnected, retrying")
                await asyncio.sleep(1)

    def start(self) -> None:
        self.task = asyncio.create_task(self.run(), name="event-hub")

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except (asyncio.CancelledError, Exception):
                pass


hub = Hub()
