from asyncio import CancelledError
from uuid import uuid4

from ..contracts.errors import ModelTimeoutError
from ..contracts.model import LedgerOutcome, Usage
from ..contracts.ports.model_gateway import RunLedgerHook


def _outcome(error: BaseException | None) -> LedgerOutcome:
    if error is None:
        return "success"
    if isinstance(error, ModelTimeoutError):
        return "timeout"
    if isinstance(error, (CancelledError, GeneratorExit)):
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
        if self._hook is not None:
            await self._hook.record(
                run_id, call_id, attempt, provider, model, usage, _outcome(error)
            )
