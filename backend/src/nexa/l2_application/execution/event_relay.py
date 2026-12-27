# ruff: noqa: E501,E701,E702,E401,E402,F401,F403,F405,I001
from __future__ import annotations
from nexa.contracts.run import EventNotification, RunEvent

RUN_EVENTS_CHANNEL = "nexa_run_events"


class EventRelay:
    def __init__(self, event_stream):
        self.event_stream = event_stream

    async def notify_committed(self, events):
        if not events:
            return
        try:
            await self.event_stream.notify_events(events)
            await self.event_stream.mark_events_published(
                [EventNotification(e.tenant_id, e.run_id, e.seq) for e in events]
            )
        except Exception:
            return

    async def flush_pending_events(self, *, max_attempts: int = 5, limit: int = 100):
        sent = failed = 0
        for event in await self.event_stream.list_unpublished_events(limit):
            n = EventNotification(event.tenant_id, event.run_id, event.seq)
            try:
                await self.event_stream.notify_events([event])
                await self.event_stream.mark_events_published([n])
                sent += 1
            except Exception:
                await self.event_stream.record_publish_failure(n, max_attempts=max_attempts)
                failed += 1
        return sent, failed
