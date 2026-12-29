import asyncio
from contextlib import suppress
from uuid import uuid4

from ..contracts.errors import ControlStoreUnavailableError, ModelTimeoutError
from ..contracts.model import LedgerOutcome, Usage
from ..contracts.ports.model_gateway import RunLedgerHook


def _outcome(error: BaseException | None) -> LedgerOutcome:
    if error is None:
        return "success"
    if isinstance(error, ModelTimeoutError):
        return "timeout"
    if isinstance(error, (asyncio.CancelledError, GeneratorExit)):
        return "cancelled"
    return "error"


class LedgerRecorder:
    def __init__(self, hook: RunLedgerHook | None) -> None:
        self._hook = hook

    @staticmethod
    def new_call_id() -> str:
        return uuid4().hex

    async def record_attempt(
        self,
        run_id: str,
        call_id: str,
        attempt: int,
        provider: str,
        model: str,
        usage: Usage,
        error: BaseException | None,
    ) -> None:
        hook = self._hook
        if hook is None:
            return

        async def persist() -> None:
            try:
                async with asyncio.timeout(4):
                    await hook.record(
                        run_id, call_id, attempt, provider, model, usage, _outcome(error)
                    )
            except TimeoutError as exc:
                raise ControlStoreUnavailableError("model attempt ledger timed out") from exc

        write = asyncio.create_task(persist())
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            # The run deadline can expire while the completed attempt is being committed.
            with suppress(Exception):
                await write
            raise
        except Exception:
            if not isinstance(error, (asyncio.CancelledError, GeneratorExit)):
                raise
