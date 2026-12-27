from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from rag_agent.agent import checkpoints


@pytest.mark.parametrize("error", [RuntimeError("migration failed"), asyncio.CancelledError()])
async def test_aopen_checkpointer_closes_pool_when_migration_fails(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    pool = MagicMock()
    pool.open = AsyncMock()
    pool.close = AsyncMock()
    conn = MagicMock()
    conn.execute = AsyncMock(side_effect=error)
    pool.connection.return_value.__aenter__.return_value = conn
    monkeypatch.setattr(checkpoints, "AsyncConnectionPool", MagicMock(return_value=pool))

    with pytest.raises(type(error)):
        await checkpoints.aopen_checkpointer("postgresql://db", "ingest_test_abc")
    conn.execute.assert_awaited_once()
    pool.open.assert_awaited_once()
    pool.close.assert_awaited_once()
