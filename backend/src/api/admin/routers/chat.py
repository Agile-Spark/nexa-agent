"""对话：POST /chat（公开 SSE）、本人历史、管理员本人轨迹、用量统计。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import aclosing
from functools import partial
from time import monotonic
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from psycopg import Error as PostgresError
from psycopg_pool import PoolClosed, PoolTimeout
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from starlette.concurrency import run_in_threadpool
from starlette.types import Message, Receive, Scope, Send

from api.admin.deps import (
    get_agent,
    get_chat_semaphore,
    get_checkpointer,
    get_search_executor,
    get_settings,
)
from api.admin.public import project_event, project_history_message, project_trace
from nexa.contracts.errors import (
    AuthorizationError,
    ChatSessionBusyError,
    ControlStoreUnavailableError,
    IdempotencyConflictError,
    ResourceNotFoundError,
    VersionConflict,
)
from nexa.contracts.ports.runstore import EventStreamPort, RunReaderPort
from nexa.contracts.run import (
    TERMINAL_RUN_STATUSES,
    RunRecord,
    RunStatus,
    validate_persistable_string,
)
from nexa.l1_interface.http.chat_compat import (
    project_done,
    project_error,
    project_json,
    project_turns,
    route_chat,
    wants_json,
)
from rag_agent.agent.authorized import AuthorizedChat, title_from_question
from rag_agent.agent.chat_sessions import ChatSessionService
from rag_agent.agent.checkpoints import ahistory_from_checkpointer
from rag_agent.agent.runtime import CANCELLED_TRACE_TIMEOUT_SECONDS
from rag_agent.identity.errors import ConflictError, NotFoundError
from rag_agent.observability.traces import TraceStore

logger = logging.getLogger(__name__)
router = APIRouter(tags=["chat"])
admin_router = APIRouter(tags=["chat"])

SESSION_ID_PATTERN = r"^[A-Za-z0-9_-]{8,64}$"
SessionIdPath = Annotated[str, Path(pattern=SESSION_ID_PATTERN)]


class ChatRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1, max_length=2000)
    session_id: str | None = Field(default=None, pattern=SESSION_ID_PATTERN)
    category: str = Field(default="", max_length=200)

    @field_validator("question")
    @classmethod
    def _not_blank(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("question 不能为空")
        return value

    @field_validator("question", "category")
    @classmethod
    def _persistable(cls, value: str) -> str:
        validate_persistable_string(value)
        return value

    @model_validator(mode="before")
    @classmethod
    def _session_id_rules(cls, data: Any) -> Any:
        if isinstance(data, dict) and "session_id" in data and data["session_id"] is None:
            raise ValueError("session_id 不能为 null")
        if isinstance(data, dict) and data.get("session_id") == "":
            raise ValueError("session_id 不能为空")
        return data


def _sessions(request: Request) -> ChatSessionService:
    settings = get_settings(request)
    return ChatSessionService(
        settings.database_url,
        settings.schema,
        lease_ttl_seconds=settings.chat_session_lease_ttl_seconds,
        lease_keeper=getattr(request.app.state, "lease_keeper", None),
        pool=getattr(request.app.state, "db_pool", None),
    )


def _traces(request: Request) -> TraceStore:
    settings = get_settings(request)
    return TraceStore(
        settings.database_url, settings.schema, pool=getattr(request.app.state, "db_pool", None)
    )


def _owner(request: Request) -> UUID:
    return request.state.principal.user_id


def _track_chat_task(request: Request, work: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
    tasks: set[asyncio.Task[None]] = request.app.state.chat_tasks
    task = asyncio.create_task(work)
    tasks.add(task)

    def finished(task: asyncio.Task[None]) -> None:
        tasks.discard(task)
        # 请求取消后，仍需取出后台删除可能产生的异常。
        if not task.cancelled():
            task.exception()

    task.add_done_callback(finished)
    return task


class _ChatResponse(Response):
    """在同一个 ASGI 生命周期内预检、监听断连、发送与释放会话。"""

    def __init__(self, body: ChatRequest, request: Request) -> None:
        super().__init__()
        self.body_params = body
        self.request = request

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        request = self.request
        if request.app.state.chat_stopping:
            await _stopping_response()(scope, receive, send)
            return
        sem = get_chat_semaphore(request)
        if sem.locked():
            await _busy_response()(scope, receive, send)
            return

        sessions = _sessions(request)
        lease_keeper = getattr(request.app.state, "lease_keeper", None)
        owner = _owner(request)
        executor = get_search_executor(request)
        loop = asyncio.get_running_loop()
        await sem.acquire()
        begin = loop.run_in_executor(
            executor, sessions.begin, owner, self.body_params.question, self.body_params.session_id
        )
        started = False
        release_task: asyncio.Task[bool] | None = None

        async def do_release() -> bool:
            try:
                authorized = await begin
            except Exception:
                return False
            else:
                try:
                    if lease_keeper is not None:
                        await loop.run_in_executor(
                            executor,
                            lease_keeper.unregister,
                            authorized.session_id,
                            authorized.request_id,
                        )
                except Exception:
                    logger.exception("注销对话租约失败 request_id=%s", authorized.request_id)
                try:
                    return await loop.run_in_executor(
                        executor,
                        partial(
                            sessions.release,
                            authorized,
                            started=started,
                            unregister_lease=False,
                        ),
                    )
                except Exception:
                    logger.exception("释放对话租约失败 request_id=%s", authorized.request_id)
                    return False
            finally:
                sem.release()

        async def release() -> bool:
            nonlocal release_task
            if release_task is None:
                release_task = asyncio.create_task(do_release())
            return await asyncio.shield(release_task)

        terminal_frame = b""

        async def send_frame(message: Message) -> None:
            nonlocal started, terminal_frame
            is_body = message["type"] == "http.response.body"
            if is_body:
                payload = message.get("body", b"")
                if started and payload.startswith((b"event: done\n", b"event: error\n")):
                    # 客户端可在终止事件后立即续问。等迭代器退出和 CAS 释放后再发送。
                    terminal_frame = payload
                    return
                if not message.get("more_body"):
                    released = await release()
                    if terminal_frame.startswith(b"event: done\n") and not released:
                        frame = _sse(
                            {
                                "event": "error",
                                "data": {
                                    "code": "internal",
                                    "message": "服务内部错误，请稍后重试。",
                                    "request_id": begin.result().request_id,
                                },
                            }
                        )
                        terminal_frame = (frame or "").encode()
                    if terminal_frame:
                        message = {**message, "body": terminal_frame}
            if disconnect.done():
                raise OSError("client disconnected")
            await send(message)
            if is_body and message.get("body") and not started:
                # Uvicorn 可能丢弃断连期间的 send 并正常返回。
                if disconnect.done():
                    raise OSError("client disconnected")
                started = True

        closing_stream = False

        async def serve() -> None:
            nonlocal closing_stream
            try:
                authorized = await asyncio.shield(begin)
            except NotFoundError:
                await release()
                raise HTTPException(status_code=404, detail="会话不存在。") from None
            except ConflictError:
                await release()
                raise HTTPException(
                    status_code=409, detail="该会话正在生成回答，请稍后再试。"
                ) from None

            response = await _prepare_chat(request, self.body_params, authorized)
            if isinstance(response, JSONResponse):
                await release()
                await response(scope, receive, send)
                return
            async with aclosing(response.body_iterator):
                try:
                    await response.stream_response(send_frame)
                except OSError:
                    # ASGI send 可能先于 receive 报告断连。
                    disconnect.cancel()
                finally:
                    closing_stream = True

        async def listen() -> None:
            while (await receive())["type"] != "http.disconnect":
                pass

        disconnect = asyncio.create_task(listen())
        stream = asyncio.create_task(serve())

        def consume_stream_result(task: asyncio.Task[None]) -> None:
            if not task.cancelled():
                task.exception()

        stream.add_done_callback(consume_stream_result)

        async def finish() -> None:
            try:
                await asyncio.wait((stream, disconnect), return_when=asyncio.FIRST_COMPLETED)
                if stream.done():
                    stream.result()
                if not disconnect.cancelled() and disconnect.done():
                    disconnect.result()
            finally:
                if not closing_stream:
                    stream.cancel()
                disconnect.cancel()
                # wait() 在超时后不等待被取消的图任务再次完成取消。
                done, _ = await asyncio.wait({stream}, timeout=CANCELLED_TRACE_TIMEOUT_SECONDS)
                if not done:
                    logger.warning("断连清理超时 session_id=%s", self.body_params.session_id)
                    stream.cancel()
                await release()

        # 在事件循环让出执行权前登记整个生命周期，停机时也能等到尚未开始的释放。
        task = _track_chat_task(request, finish())
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            disconnect.cancel()
            await asyncio.shield(task)
            raise


def _busy_response() -> JSONResponse:
    return JSONResponse(
        status_code=429,
        content={"detail": "当前并发对话已达上限，请稍后再试。"},
        headers={"Retry-After": "1", "Cache-Control": "no-store"},
    )


def _stopping_response() -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "服务正在关闭，请稍后重试。"})


def _sse(event: dict[str, Any]) -> str | None:
    projected = project_event(event)
    if projected is None:
        return None
    data = json.dumps(projected["data"], ensure_ascii=False, default=str)
    return f"event: {projected['event']}\ndata: {data}\n\n"


def _preflight_error(status_code: int, detail: str, request_id: str) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"detail": detail, "request_id": request_id},
        headers={"Cache-Control": "no-store", "X-Request-ID": request_id},
    )


@router.post("/chat", response_model=None)
async def chat(body: ChatRequest, request: Request) -> Response:
    if request.app.state.use_legacy_chat:
        return _ChatResponse(body, request)
    return _CompatChatResponse(body, request)


async def _wait_for_run(
    reader: RunReaderPort, events: EventStreamPort, run: RunRecord, poll_seconds: float
) -> tuple[RunRecord, str]:
    while True:
        current = await reader.get_run(run.tenant_id, run.run_id)
        if current is None:
            raise ControlStoreUnavailableError("Run disappeared while waiting.")
        if current.status in TERMINAL_RUN_STATUSES:
            break
        await asyncio.sleep(poll_seconds)
    if current.status == RunStatus.FAILED:
        cursor = 0
        error = ""
        while page := await events.list_events_after(
            run.tenant_id, run.run_id, cursor, through_seq=current.last_seq
        ):
            for event in page:
                if event.event_type == "run.failed":
                    error = str(event.payload.get("error_code", ""))
            cursor = page[-1].seq
            if cursor == current.last_seq:
                break
        return current, error
    return current, ""


class _CompatChatResponse(Response):
    def __init__(self, body: ChatRequest, request: Request) -> None:
        super().__init__()
        self.params = body
        self.request = request

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        state = self.request.app.state
        if getattr(state, "chat_stopping", True):
            await _stopping_response()(scope, receive, send)
            return
        sem = get_chat_semaphore(self.request)
        if sem.locked():
            await _busy_response()(scope, receive, send)
            return
        await sem.acquire()
        held = True

        def release() -> None:
            nonlocal held
            if held:
                sem.release()
                held = False

        async def serve() -> None:
            try:
                await self._serve(scope, receive, send, release)
            except OSError:
                pass  # ASGI send can observe a disconnected client before receive does.
            finally:
                release()

        async def listen() -> None:
            while (await receive())["type"] != "http.disconnect":
                pass

        serving = asyncio.create_task(serve())
        disconnect = asyncio.create_task(listen())

        async def finish() -> None:
            try:
                await asyncio.wait((serving, disconnect), return_when=asyncio.FIRST_COMPLETED)
                if serving.done():
                    serving.result()
            finally:
                for task in (serving, disconnect):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(serving, disconnect, return_exceptions=True)
                release()

        tracked = _track_chat_task(self.request, finish())
        try:
            await asyncio.shield(tracked)
        except asyncio.CancelledError:
            disconnect.cancel()
            await asyncio.shield(tracked)
            raise

    async def _serve(
        self, scope: Scope, receive: Receive, send: Send, release: Callable[[], None]
    ) -> None:
        state = self.request.app.state
        ctx = self.request.state.security_context
        service, stream = state.run_service, state.run_event_stream
        container = state.nexa_container
        if not service or not stream or not container or not container.model_gateway:
            release()
            response = _preflight_error(503, "对话服务暂不可用，请稍后重试。", ctx.request_id)
            await response(scope, receive, send)
            return
        scene, payload = route_chat(self.params.question, self.params.category)
        started = monotonic()
        try:
            session_id = self.params.session_id
            if session_id:
                # Legacy lease recovery may lock that row on its own connection.
                await _authorize_legacy_history(self.request, session_id)
            result = await service.create_run(
                ctx,
                scene_id=scene,
                input_payload=payload,
                session_id=session_id,
                chat_compat=True,
                legacy_chat_history=partial(_legacy_history, self.request, session_id)
                if session_id
                else None,
            )
        except (
            AuthorizationError,
            ConflictError,
            IdempotencyConflictError,
            ResourceNotFoundError,
            ControlStoreUnavailableError,
            VersionConflict,
        ) as exc:
            release()
            if isinstance(exc, AuthorizationError):
                code, detail = 403, "没有访问所请求资源的权限。"
            elif isinstance(exc, ResourceNotFoundError):
                code, detail = 404, "会话或对话场景不存在。"
            elif isinstance(exc, VersionConflict):
                code, detail = 409, "当前版本不可用。"
            elif isinstance(exc, (IdempotencyConflictError, ConflictError)):
                code, detail = 409, "该会话正在生成回答，请稍后再试。"
            else:
                code, detail = 503, "对话服务暂不可用，请稍后重试。"
            await _preflight_error(code, detail, ctx.request_id)(scope, receive, send)
            return

        run = result.run
        timeout = container.settings.chat_compat_timeout_seconds
        poll = min(container.settings.sse_poll_interval_seconds, 0.25)

        async def terminal() -> tuple[RunRecord | None, str]:
            try:
                async with asyncio.timeout(timeout):
                    return await _wait_for_run(service, stream, run, poll)
            except TimeoutError:
                return None, "chat_compat_timeout"
            except ControlStoreUnavailableError as exc:
                return None, exc.code
            except Exception:
                logger.exception("读取兼容对话终态失败 request_id=%s", ctx.request_id)
                return None, "internal"

        if wants_json(",".join(self.request.headers.getlist("accept"))):
            current, error = await terminal()
            if current and current.status == RunStatus.SUCCEEDED:
                code, content = 200, project_json(current, scene)
            else:
                code, content = project_error(
                    current.status if current else None, error, ctx.request_id
                )
            release()
            await JSONResponse(content, status_code=code, headers={"Cache-Control": "no-store"})(
                scope, receive, send
            )
            return

        async def frames() -> AsyncGenerator[str, None]:
            # Successful Runs and errors have already been projected by the compatibility layer.
            yield _compat_frame(
                "meta", {"request_id": ctx.request_id, "session_id": run.session_id}
            )
            current, error = await terminal()
            release()
            if current and current.status == RunStatus.SUCCEEDED:
                yield _compat_frame(
                    "done", project_done(current, round((monotonic() - started) * 1000))
                )
            else:
                _, content = project_error(
                    current.status if current else None, error, ctx.request_id
                )
                yield _compat_frame("error", content)

        response = StreamingResponse(
            frames(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )
        async with aclosing(response.body_iterator):
            await response.stream_response(send)


def _compat_frame(name: str, payload: dict[str, Any]) -> str:
    return f"event: {name}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


async def _prepare_chat(
    request: Request, body: ChatRequest, authorized: AuthorizedChat
) -> StreamingResponse | JSONResponse:
    try:
        agent = await get_agent(request)
    except HTTPException as exc:
        detail = exc.detail if isinstance(exc.detail, str) else "对话模型暂不可用，请稍后重试。"
        return _preflight_error(exc.status_code, detail, authorized.request_id)
    except Exception:
        return _preflight_error(503, "对话服务暂不可用，请稍后重试。", authorized.request_id)

    async def events() -> AsyncGenerator[str, None]:
        try:
            async with aclosing(
                agent.astream_chat(body.question, authorized, category=body.category)
            ) as stream:
                async for event in stream:
                    if event["event"] == "error":
                        event = {
                            **event,
                            "data": {**event["data"], "request_id": authorized.request_id},
                        }
                    if frame := _sse(event):
                        yield frame
        except Exception:
            frame = _sse(
                {
                    "event": "error",
                    "data": {
                        "code": "internal",
                        "message": "服务内部错误，请稍后重试。",
                        "request_id": authorized.request_id,
                    },
                }
            )
            if frame is not None:
                yield frame

    try:
        return StreamingResponse(
            events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )
    except Exception:
        return _preflight_error(500, "服务内部错误，请稍后重试。", authorized.request_id)


def _projection(request: Request):
    state = request.app.state
    if state.use_legacy_chat or not state.nexa_container:
        return None
    return state.nexa_container.chat_compat


@router.get("/chat/sessions")
async def list_sessions(
    request: Request, limit: Annotated[int, Query(ge=1, le=500)] = 100
) -> dict[str, Any]:
    owner = _owner(request)
    rows = await run_in_threadpool(_sessions(request).list_visible, owner, limit)
    if projection := _projection(request):
        try:
            projected = await projection.list_sessions(request.state.security_context, limit)
        except ControlStoreUnavailableError as exc:
            raise HTTPException(503, "对话服务暂不可用。") from exc
        by_id = {
            row["session_id"]: {**row, "title": title_from_question(row["title"])}
            for row in projected
        }
        for row in rows:
            if matching := by_id.get(row["session_id"]):
                row = {**row, "updated_at": max(row["updated_at"], matching["updated_at"])}
            by_id[row["session_id"]] = row
        rows = sorted(
            by_id.values(), key=lambda row: (row["updated_at"], row["session_id"]), reverse=True
        )[:limit]
    traces = _traces(request)

    def summarize() -> list[dict[str, Any]]:
        return [
            {
                "session_id": row["session_id"],
                "title": row["title"],
                "created_at": row["created_at"].isoformat(),
                "updated_at": row["updated_at"].isoformat(),
                **traces.owned_totals(row["session_id"], str(owner)),
            }
            for row in rows
        ]

    return {"sessions": await run_in_threadpool(summarize)}


async def _authorize_legacy_history(request: Request, session_id: str) -> AuthorizedChat | None:
    try:
        return await asyncio.get_running_loop().run_in_executor(
            get_search_executor(request),
            _sessions(request).authorize_read,
            _owner(request),
            session_id,
        )
    except NotFoundError:
        return None
    except (PostgresError, PoolClosed, PoolTimeout, OSError) as exc:
        raise ControlStoreUnavailableError("chat history store unavailable") from exc


async def _legacy_history(request: Request, session_id: str) -> list[dict[str, Any]] | None:
    executor = get_search_executor(request)
    loop = asyncio.get_running_loop()
    sessions = _sessions(request)
    owner = _owner(request)
    try:
        authorized = await _authorize_legacy_history(request, session_id)
        if authorized is None:
            return None
        messages = await ahistory_from_checkpointer(get_checkpointer(request), authorized.thread_id)
        await loop.run_in_executor(executor, sessions.require_visible, owner, session_id)
    except (PostgresError, PoolClosed, PoolTimeout, OSError) as exc:
        raise ControlStoreUnavailableError("chat history store unavailable") from exc
    return [project_history_message(item) for item in messages]


async def _compat_history(request: Request, session_id: str) -> list[dict[str, Any]] | None:
    try:
        legacy = await _legacy_history(request, session_id)
    except NotFoundError as exc:
        raise ResourceNotFoundError("会话不存在。") from exc
    if not (projection := _projection(request)):
        return legacy
    turns = await projection.turns(request.state.security_context, session_id)
    if any(row["status"] not in TERMINAL_RUN_STATUSES for row in turns):
        raise ChatSessionBusyError("该会话正在生成回答，请稍后再试。")
    if legacy is None and not turns:
        return None
    return [*(legacy or ()), *project_turns(turns)]


@router.get("/chat/sessions/{session_id}/messages")
async def session_messages(session_id: SessionIdPath, request: Request) -> dict[str, Any]:
    try:
        messages = await _compat_history(request, session_id)
        if messages is None:
            raise ResourceNotFoundError("会话不存在。")
    except ResourceNotFoundError as exc:
        raise HTTPException(404, "会话不存在。") from exc
    except (ConflictError, ChatSessionBusyError) as exc:
        raise HTTPException(409, "该会话正在生成回答，请稍后再试。") from exc
    except ControlStoreUnavailableError as exc:
        raise HTTPException(503, "对话服务暂不可用。") from exc
    return {"session_id": session_id, "messages": messages}


@router.get("/chat/sessions/{session_id}/usage")
async def session_usage(session_id: SessionIdPath, request: Request) -> dict[str, Any]:
    owner = _owner(request)
    try:
        await run_in_threadpool(_sessions(request).authorize_usage, owner, session_id)
    except NotFoundError as exc:
        projection = _projection(request)
        try:
            if not projection or not await projection.turns(
                request.state.security_context, session_id, limit=1
            ):
                raise HTTPException(404, "会话不存在。") from exc
        except ControlStoreUnavailableError as unavailable:
            raise HTTPException(503, "对话服务暂不可用。") from unavailable
    except ConflictError as exc:
        raise HTTPException(409, "该会话正在生成回答，请稍后再试。") from exc
    return await run_in_threadpool(_traces(request).session_usage, session_id, str(owner))


@admin_router.get("/chat/usage/stats")
def usage_stats(request: Request, days: Annotated[int, Query(ge=1, le=90)] = 30) -> dict[str, Any]:
    return _traces(request).usage_stats(days)


@router.delete("/chat/sessions/{session_id}", status_code=204)
async def delete_session(session_id: SessionIdPath, request: Request) -> Response:
    if request.app.state.chat_stopping:
        return _stopping_response()
    loop = asyncio.get_running_loop()
    executor = get_search_executor(request)
    sessions = _sessions(request)
    owner = _owner(request)

    async def delete() -> None:
        authorized: AuthorizedChat | None = None

        async def begin_legacy() -> bool:
            nonlocal authorized
            try:
                authorized = await loop.run_in_executor(
                    executor, sessions.begin_delete, owner, session_id
                )
            except NotFoundError:
                return False
            return True

        try:
            if projection := _projection(request):
                await projection.begin_delete(
                    request.state.security_context, session_id, begin_legacy
                )
            elif not await begin_legacy():
                raise ResourceNotFoundError("会话不存在。")
        except ResourceNotFoundError as exc:
            raise HTTPException(404, "会话不存在。") from exc
        except (ConflictError, ChatSessionBusyError) as exc:
            raise HTTPException(409, "该会话正在生成回答，请稍后再试。") from exc
        except ControlStoreUnavailableError as exc:
            raise HTTPException(503, "删除未完成，请稍后重试。") from exc
        if authorized is not None:
            try:
                await sessions.afinish_delete(
                    authorized, get_checkpointer(request), _traces(request), executor=executor
                )
            except Exception as exc:
                raise HTTPException(503, "删除未完成，请稍后重试。") from exc

    task = _track_chat_task(request, delete())
    await asyncio.shield(task)
    return Response(status_code=204)


@admin_router.get("/chat/traces/{trace_id}")
def get_trace(
    trace_id: Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")], request: Request
) -> dict[str, Any]:
    principal = request.state.principal
    trace = _traces(request).get_owned(trace_id, principal.user_id_text)
    if trace is None:
        raise HTTPException(status_code=404, detail="轨迹不存在。")
    return project_trace(trace)
