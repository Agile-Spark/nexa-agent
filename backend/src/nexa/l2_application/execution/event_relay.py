import logging
from collections.abc import Sequence

from nexa.contracts.errors import ControlStoreUnavailableError
from nexa.contracts.ports.runstore import EventStreamPort
from nexa.contracts.run import EventNotification, RunEvent

logger = logging.getLogger(__name__)


class EventRelay:
    def __init__(self, event_stream: EventStreamPort, *, max_attempts: int = 5):
        self.event_stream = event_stream
        self.max_attempts = max_attempts

    async def _publish(self, events: Sequence[RunEvent], max_attempts: int) -> bool:
        notifications = [EventNotification(e.tenant_id, e.run_id, e.seq) for e in events]
        try:
            await self.event_stream.notify_events(events)
        except ControlStoreUnavailableError:
            logger.warning("Run event notification failed", exc_info=True)
            for notification in notifications:
                try:
                    await self.event_stream.record_publish_failure(
                        notification, max_attempts=max_attempts
                    )
                except ControlStoreUnavailableError:
                    logger.warning("Could not record run event notification failure", exc_info=True)
            return False
        try:
            await self.event_stream.mark_events_published(notifications)
        except ControlStoreUnavailableError:
            logger.warning("Could not mark run events published", exc_info=True)
            return False
        return True

    async def notify_committed(self, events: Sequence[RunEvent]) -> None:
        if events:
            await self._publish(events, self.max_attempts)

    async def flush_pending_events(self, *, limit: int = 100) -> tuple[int, int]:
        sent = failed = 0
        for event in await self.event_stream.list_unpublished_events(limit):
            if await self._publish((event,), self.max_attempts):
                sent += 1
            else:
                failed += 1
        return sent, failed
