from collections.abc import Awaitable, Callable

from .budget import BudgetTracker


async def run_steps[State](
    state: State,
    step: Callable[[State], Awaitable[State]],
    is_done: Callable[[State], bool],
    budget: BudgetTracker,
) -> State:
    while not is_done(state):
        budget.step()
        state = await step(state)
        budget.remaining_seconds()
    return state
