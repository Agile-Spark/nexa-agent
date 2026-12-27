# ruff: noqa: E501,B008,I001,F401
from __future__ import annotations

import asyncio
import json
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from api.admin.deps import require_runs_read
from nexa.contracts.errors import InvalidCursorError
from nexa.contracts.run import EventCursor, TERMINAL_RUN_STATUSES

router = APIRouter()


def _container(request):
    c = getattr(request.app.state, "nexa_container", None)
    stream = getattr(c, "event_stream", None) if c else None
    store = getattr(c, "run_store", None) if c else None
    return store, stream


def _parse_cursor(run_id, header, query):
    if header and query and header != query:
        raise HTTPException(400, "游标不一致")
    raw = header or query
    if not raw:
        return 0
    try:
        cursor = EventCursor.parse(raw)
    except ValueError as exc:
        raise HTTPException(400, "非法游标") from exc
    if cursor.run_id != run_id:
        raise HTTPException(400, "非法游标")
    return cursor.seq


def _frame(event):
    return f"id: {event.run_id}:{event.seq}\nevent: {event.event_type}\ndata: {json.dumps(event.payload, ensure_ascii=False)}\n\n"


@router.get("/runs/{run_id}/events")
async def run_events(
    run_id: str,
    request: Request,
    _auth=Depends(require_runs_read),
    last_event_id: str | None = Query(default=None),
    last_event_header: str | None = Header(default=None, alias="Last-Event-ID"),
):
    store, stream = _container(request)
    if store is None or stream is None:
        raise HTTPException(503, "运行服务尚未初始化")
    run = await store.get_run(request.state.security_context.tenant_id, run_id)
    if run is None:
        raise HTTPException(404, "run not found")
    cursor = _parse_cursor(run_id, last_event_header, last_event_id)

    async def body():
        sent = cursor
        try:
            while True:
                events = await stream.list_events_after(
                    request.state.security_context.tenant_id, run_id, sent, visibility="client"
                )
                for event in events:
                    if event.seq <= sent:
                        continue
                    sent = event.seq
                    yield _frame(event)
                current = await store.get_run(request.state.security_context.tenant_id, run_id)
                if current and current.status in TERMINAL_RUN_STATUSES and sent >= current.last_seq:
                    break
                if await request.is_disconnected():
                    break
                await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        body(),
        media_type="text/event-stream; charset=utf-8",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
