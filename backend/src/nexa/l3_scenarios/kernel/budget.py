import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from math import isfinite
from time import monotonic

from nexa.contracts.errors import DomainError
from nexa.contracts.model import Usage


class BudgetExceeded(DomainError):
    code = "budget_exceeded"


@dataclass(frozen=True, slots=True)
class BudgetLimits:
    max_steps: int = 16
    max_model_calls: int = 4
    max_tool_calls: int = 8
    max_total_tokens: int = 16_384
    max_wall_seconds: float = 60

    def __post_init__(self) -> None:
        if (
            min(self.max_steps, self.max_model_calls, self.max_tool_calls, self.max_total_tokens)
            < 0
        ):
            raise ValueError("budget limits cannot be negative")
        if not isfinite(self.max_wall_seconds) or self.max_wall_seconds < 0:
            raise ValueError("wall time budget must be finite and non-negative")


class BudgetTracker:
    def __init__(self, limits: BudgetLimits, *, clock: Callable[[], float] = monotonic) -> None:
        self.limits = limits
        self.steps = self.model_calls = self.tool_calls = self.total_tokens = 0
        self._clock = clock
        self._deadline = clock() + limits.max_wall_seconds

    def remaining_seconds(self) -> float:
        remaining = self._deadline - self._clock()
        if remaining <= 0:
            raise BudgetExceeded("max_wall_seconds")
        return remaining

    async def wait[Result](self, operation: Callable[[], Awaitable[Result]]) -> Result:
        deadline = asyncio.timeout(self.remaining_seconds())
        try:
            async with deadline:
                result = await operation()
        except TimeoutError as exc:
            if deadline.expired():
                raise BudgetExceeded("max_wall_seconds") from exc
            raise
        if deadline.expired():
            raise BudgetExceeded("max_wall_seconds")
        self.remaining_seconds()
        return result

    def remaining_tokens(self) -> int:
        self.remaining_seconds()
        remaining = self.limits.max_total_tokens - self.total_tokens
        if remaining <= 0:
            raise BudgetExceeded("max_total_tokens")
        return remaining

    def _check(self, used: int, maximum: int, limit: str) -> None:
        self.remaining_tokens()
        if used >= maximum:
            raise BudgetExceeded(limit)

    def step(self) -> None:
        self._check(self.steps, self.limits.max_steps, "max_steps")
        self.steps += 1

    def model_call(self) -> None:
        self._check(self.model_calls, self.limits.max_model_calls, "max_model_calls")
        self.model_calls += 1

    def tool_call(self) -> None:
        self._check(self.tool_calls, self.limits.max_tool_calls, "max_tool_calls")
        self.tool_calls += 1

    def record_usage(self, usage: Usage) -> None:
        self.total_tokens += max(
            usage.total_tokens, usage.prompt_tokens + usage.completion_tokens, 0
        )
        self.remaining_seconds()
        if self.total_tokens > self.limits.max_total_tokens:
            raise BudgetExceeded("max_total_tokens")
