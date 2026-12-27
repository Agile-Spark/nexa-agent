from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from starlette.types import Receive, Scope, Send

from api.admin.deps import require_runs_read
from nexa.contracts.errors import ControlStoreUnavailableError
from nexa.contracts.ports.runstore import EventStreamPort, RunReaderPort
from nexa.contracts.run import (
    TERMINAL_RUN_STATUSES,
    EventCursor,
    EventNotification,
    RunEvent,
    RunRecord,
)

router = APIRouter()
logger = logging.getLogger(__name__)
_PAGE_SIZE = 100


def _parse_cursor(run_id: str, header: str | None, query: str | None) -> int:
    if header is not None and query is not None and header != query:
        raise HTTPException(400, "游标不一致")
    raw = header if header is not None else query
    if raw is None:
        return 0
    try:
        cursor = EventCursor.parse(raw)
    except ValueError as exc:
        raise HTTPException(400, "非法游标") from exc
    if cursor.run_id != run_id or cursor.seq > 2_147_483_647:
        raise HTTPException(400, "非法游标")
    return cursor.seq


def _frame(event: RunEvent) -> bytes:
    payload = json.dumps(event.payload, ensure_ascii=False)
    return (
        f"id: {event.run_id}:{event.seq}\nevent: {event.event_type}\ndata: {payload}\n\n".encode()
    )


class RunEventResponse(Response):
    media_type = "text/event-stream"

    def __init__(
        self,
        run: RunRecord,
        cursor: int,
        reader: RunReaderPort,
        stream: EventStreamPort,
        *,
        poll_interval: float,
        heartbeat_interval: float,
    ) -> None:
        super().__init__(headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})
        del self.headers["content-length"]
        self.run, self.cursor, self.reader, self.stream = run, cursor, reader, stream
        self.poll_interval, self.heartbeat_interval = poll_interval, heartbeat_interval

    async def _page(self, sent: int) -> tuple[tuple[RunEvent, ...], bool]:
        tenant_id, run_id = self.run.tenant_id, self.run.run_id
        events = await self.stream.list_events_after(tenant_id, run_id, sent, limit=_PAGE_SIZE)
        current = await self.reader.get_run(tenant_id, run_id)
        if current is None:
            return events, True
        if current.status not in TERMINAL_RUN_STATUSES:
            return events, False
        last_seq = events[-1].seq if events else sent
        if last_seq >= current.last_seq:
            return events, True
        if len(events) < _PAGE_SIZE:
            # The terminal commit may have landed after the first read. A bounded
            # read after observing it also accounts for internal events at the tail.
            events += await self.stream.list_events_after(
                tenant_id,
                run_id,
                last_seq,
                limit=_PAGE_SIZE - len(events),
                through_seq=current.last_seq,
            )
        return events, len(events) < _PAGE_SIZE or events[-1].seq >= current.last_seq

    async def _send(self, scope: Scope, receive: Receive, send: Send) -> None:
        started = False
        try:
            async with self.stream.listen_run_events(
                self.run.tenant_id, self.run.run_id
            ) as notifications:
                sent = self.cursor
                events, terminal = await self._page(sent)
                await send(
                    {"type": "http.response.start", "status": 200, "headers": self.raw_headers}
                )
                started = True
                await self._stream(send, sent, events, terminal, notifications)
        except ControlStoreUnavailableError as exc:
            if not started:
                await JSONResponse({"detail": str(exc)}, status_code=503)(scope, receive, send)
                return
            logger.warning("Run event stream interrupted", exc_info=True)
        if started:
            await send({"type": "http.response.body", "body": b"", "more_body": False})

    async def _stream(
        self,
        send: Send,
        sent: int,
        events: tuple[RunEvent, ...],
        terminal: bool,
        notifications: AsyncGenerator[EventNotification, None],
    ) -> None:
        async def receive_notification():
            return await anext(notifications)

        loop = asyncio.get_running_loop()
        now = loop.time()
        next_poll_at = now + self.poll_interval
        next_heartbeat_at = now + self.heartbeat_interval
        notify = asyncio.create_task(receive_notification())
        try:
            while True:
                for event in events:
                    await send(
                        {"type": "http.response.body", "body": _frame(event), "more_body": True}
                    )
                    sent = event.seq
                if events:
                    next_heartbeat_at = loop.time() + self.heartbeat_interval
                if terminal:
                    return
                if len(events) == _PAGE_SIZE:
                    events, terminal = await self._page(sent)
                    next_poll_at = loop.time() + self.poll_interval
                    continue
                now = loop.time()
                if now >= next_heartbeat_at:
                    await send(
                        {
                            "type": "http.response.body",
                            "body": b": heartbeat\n\n",
                            "more_body": True,
                        }
                    )
                    next_heartbeat_at = loop.time() + self.heartbeat_interval
                timeout = max(0.0, min(next_poll_at, next_heartbeat_at) - loop.time())
                done, _ = await asyncio.wait((notify,), timeout=timeout)
                if done:
                    notify.result()
                    notify = asyncio.create_task(receive_notification())
                if done or loop.time() >= next_poll_at:
                    events, terminal = await self._page(sent)
                    next_poll_at = loop.time() + self.poll_interval
                else:
                    events = ()
        finally:
            notify.cancel()
            await asyncio.gather(notify, return_exceptions=True)
            await notifications.aclose()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def disconnect():
            while (await receive())["type"] != "http.disconnect":
                pass

        writer = asyncio.create_task(self._send(scope, receive, send))
        reader = asyncio.create_task(disconnect())
        try:
            done, _ = await asyncio.wait((writer, reader), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except OSError:
            return
        finally:
            for task in (writer, reader):
                task.cancel()
            await asyncio.gather(writer, reader, return_exceptions=True)


@router.get("/runs/{run_id}/events", response_class=RunEventResponse)
async def run_events(
    run_id: str,
    request: Request,
    run: Annotated[RunRecord, Depends(require_runs_read)],
    last_event_id: str | None = Query(default=None),
    last_event_header: str | None = Header(default=None, alias="Last-Event-ID"),
):
    cursor = _parse_cursor(run_id, last_event_header, last_event_id)
    stream = getattr(request.app.state, "run_event_stream", None)
    if stream is None:
        raise HTTPException(503, "运行服务尚未初始化")
    return RunEventResponse(
        run,
        cursor,
        request.app.state.run_service,
        stream,
        poll_interval=request.app.state.run_sse_poll,
        heartbeat_interval=request.app.state.run_sse_heartbeat,
    )
