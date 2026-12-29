from dataclasses import asdict

from psycopg import AsyncConnection, Error
from psycopg.types.json import Jsonb

from nexa.contracts.errors import ControlStoreUnavailableError
from nexa.contracts.model import LedgerOutcome, Usage


class PostgresModelRunLedger:
    """Persist model attempt accounting in the existing private audit log."""

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url

    async def record(
        self,
        run_id: str,
        call_id: str,
        attempt: int,
        provider: str,
        model: str,
        usage: Usage,
        outcome: LedgerOutcome,
    ) -> None:
        if not run_id:
            return
        try:
            async with await AsyncConnection.connect(
                self._database_url,
                connect_timeout=3,
                options="-c statement_timeout=3000 -c lock_timeout=3000",
            ) as conn:
                cursor = await conn.execute(
                    """
                    INSERT INTO control.audit_logs (
                        tenant_id, audit_id, principal_id, action, target, result, payload_jsonb
                    )
                    SELECT tenant_id, %s, principal_id, 'model:attempt', run_id, %s, %s
                    FROM runtime.runs WHERE run_id = %s
                    """,
                    (
                        f"model:{call_id}:{attempt}",
                        outcome,
                        Jsonb(
                            {
                                "run_id": run_id,
                                "call_id": call_id,
                                "attempt": attempt,
                                "provider": provider,
                                "model": model,
                                "usage": asdict(usage),
                            }
                        ),
                        run_id,
                    ),
                )
                if cursor.rowcount != 1:
                    raise ControlStoreUnavailableError("model attempt must refer to one run")
        except (Error, OSError) as exc:
            raise ControlStoreUnavailableError("model attempt ledger unavailable") from exc
