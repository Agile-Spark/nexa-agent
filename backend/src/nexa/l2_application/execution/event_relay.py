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

    async def _publish(self, event: RunEvent) -> bool | None:
        notification = EventNotification(event.tenant_id, event.run_id, event.seq)
        try:
            return True if await self.event_stream.publish_event(notification) else None
        except ControlStoreUnavailableError:
            logger.warning("Run event notification failed", exc_info=True)
            try:
                await self.event_stream.record_publish_failure(
                    notification, max_attempts=self.max_attempts
                )
            except ControlStoreUnavailableError:
                logger.warning("Could not record run event notification failure", exc_info=True)
            return False

    async def notify_committed(self, events: Sequence[RunEvent]) -> None:
        for event in events:
            await self._publish(event)

    async def flush_pending_events(self, *, limit: int = 100) -> tuple[int, int]:
        sent = failed = 0
        for event in await self.event_stream.list_unpublished_events(limit):
            published = await self._publish(event)
            if published is True:
                sent += 1
            elif published is False:
                failed += 1
        return sent, failed
