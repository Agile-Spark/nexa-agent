from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any, Literal

from psycopg import AsyncConnection
from psycopg import Error as PostgresError
from psycopg.errors import UniqueViolation
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, PoolClosed, PoolTimeout

from nexa.contracts.errors import (
    ApprovalMismatch,
    ControlStoreUnavailableError,
    ReplayBlocked,
    StaleLease,
    VersionConflict,
)
from nexa.contracts.tool import (
    OperationRecord,
    ReserveDecision,
    ReserveOperationRequest,
    ReserveOperationResult,
)

_PAYLOAD_FIELDS = (
    "run_id",
    "logical_step",
    "tool_name",
    "tool_version",
    "target_resource",
    "canonical_args_hash",
)
_RECONCILE_STATUSES = frozenset({"intent", "in_flight", "unknown", "manual_review"})


class PostgresOperationLedgerRepository:
    def __init__(
        self,
        database_url: str,
        *,
        pool: AsyncConnectionPool | None = None,
        read_only: bool = False,
    ) -> None:
        self.database_url = database_url
        self.pool = pool
        self._read_only = read_only

    @asynccontextmanager
    async def _conn(self) -> AsyncIterator[AsyncConnection[DictRow]]:
        try:
            if self.pool is not None:
                async with self.pool.connection() as conn:
                    yield conn
            else:
                async with await AsyncConnection.connect(
                    self.database_url,
                    row_factory=dict_row,
                    options="-c search_path=runtime,public",
                ) as conn:
                    yield conn
        except (PostgresError, PoolTimeout, PoolClosed, OSError) as exc:
            raise ControlStoreUnavailableError("operation ledger unavailable") from exc

    @staticmethod
    def _record_from_row(row: Mapping[str, Any]) -> OperationRecord:
        payload = row.get("result_payload")
        return OperationRecord(
            tenant_id=row["tenant_id"],
            operation_id=row["operation_id"],
            run_id=row["run_id"],
            logical_step=row["logical_step"],
            tool_name=row["tool_name"],
            tool_version=row["tool_version"],
            target_resource=row["target_resource"],
            canonical_args_hash=row["canonical_args_hash"],
            approval_id=row["approval_id"],
            fencing_token=int(row["fencing_token"]),
            status=row["status"],
            updated_at=row["updated_at"],
            provider_ref=row.get("provider_ref"),
            result_payload=dict(payload) if payload is not None else None,
        )

    def _require_writable(self) -> None:
        if self._read_only:
            raise ReplayBlocked("operation ledger is read-only")

    @staticmethod
    def _payload_matches(existing: OperationRecord, req: ReserveOperationRequest) -> bool:
        return all(getattr(existing, field) == getattr(req, field) for field in _PAYLOAD_FIELDS)

    @classmethod
    def _assert_payload(cls, existing: OperationRecord, req: ReserveOperationRequest) -> None:
        if not cls._payload_matches(existing, req):
            raise ApprovalMismatch(
                "operation id payload conflict",
                detail={
                    "reason": "operation_id_payload_conflict",
                    "operation_id": req.operation_id,
                },
            )

    @classmethod
    def _existing_result(
        cls, existing: OperationRecord, req: ReserveOperationRequest
    ) -> ReserveOperationResult:
        cls._assert_payload(existing, req)
        if existing.status == "succeeded":
            return ReserveOperationResult(ReserveDecision.REUSE, existing)
        if existing.status in _RECONCILE_STATUSES:
            return ReserveOperationResult(ReserveDecision.RECONCILE, existing)
        if existing.status == "failed":
            raise VersionConflict(
                "operation already failed",
                detail={"operation_id": req.operation_id, "status": "failed"},
            )
        raise VersionConflict(
            "operation status is not reservable",
            detail={"operation_id": req.operation_id, "status": existing.status},
        )

    async def get_operation(self, tenant_id: str, operation_id: str) -> OperationRecord | None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    """SELECT * FROM runtime.operation_ledger
                       WHERE tenant_id=%s AND operation_id=%s""",
                    (tenant_id, operation_id),
                )
            ).fetchone()
            return self._record_from_row(row) if row else None

    async def get_approval_binding(
        self, tenant_id: str, approval_id: str
    ) -> tuple[str, bool] | None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    """SELECT status, (expires_at <= clock_timestamp()) AS expired
                       FROM runtime.approvals
                       WHERE tenant_id=%s AND approval_id=%s""",
                    (tenant_id, approval_id),
                )
            ).fetchone()
            if row is None:
                return None
            return str(row["status"]), bool(row["expired"])

    async def _peek_operation(
        self, conn: AsyncConnection[DictRow], tenant_id: str, operation_id: str
    ) -> Mapping[str, Any] | None:
        return await (
            await conn.execute(
                """SELECT run_id FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s""",
                (tenant_id, operation_id),
            )
        ).fetchone()

    async def _locked_operation(
        self, conn: AsyncConnection[DictRow], tenant_id: str, operation_id: str
    ) -> OperationRecord | None:
        row = await (
            await conn.execute(
                """SELECT * FROM runtime.operation_ledger
                   WHERE tenant_id=%s AND operation_id=%s FOR UPDATE""",
                (tenant_id, operation_id),
            )
        ).fetchone()
        return self._record_from_row(row) if row else None

    @staticmethod
    def _lease_matches(row: Mapping[str, Any] | None, lease_owner: str, fencing_token: int) -> bool:
        return not (
            row is None
            or row["status"] != "running"
            or not row["lease_valid"]
            or row["lease_owner"] != lease_owner
            or int(row["fencing_token"]) != fencing_token
        )

    def _raise_if_stale(
        self, row: Mapping[str, Any] | None, lease_owner: str, fencing_token: int
    ) -> Mapping[str, Any]:
        if not self._lease_matches(row, lease_owner, fencing_token):
            raise StaleLease("stale lease or fencing token")
        assert row is not None
        return row

    async def _lock_run(
        self,
        conn: AsyncConnection[DictRow],
        tenant_id: str,
        run_id: str,
        *,
        exclusive: bool,
    ) -> Mapping[str, Any] | None:
        if exclusive:
            sql = """SELECT *, (lease_until > clock_timestamp()) AS lease_valid
                     FROM runtime.runs
                     WHERE tenant_id=%s AND run_id=%s FOR UPDATE"""
        else:
            sql = """SELECT *, (lease_until > clock_timestamp()) AS lease_valid
                     FROM runtime.runs
                     WHERE tenant_id=%s AND run_id=%s FOR SHARE"""
        return await (await conn.execute(sql, (tenant_id, run_id))).fetchone()

    async def _revalidate_lease(
        self,
        conn: AsyncConnection[DictRow],
        tenant_id: str,
        run_id: str,
        lease_owner: str,
        fencing_token: int,
    ) -> Mapping[str, Any]:
        row = await (
            await conn.execute(
                """SELECT *, (lease_until > clock_timestamp()) AS lease_valid
                   FROM runtime.runs
                   WHERE tenant_id=%s AND run_id=%s""",
                (tenant_id, run_id),
            )
        ).fetchone()
        return self._raise_if_stale(row, lease_owner, fencing_token)

    async def assert_active_lease(
        self,
        *,
        tenant_id: str,
        run_id: str,
        lease_owner: str,
        fencing_token: int,
    ) -> None:
        async with self._conn() as conn:
            row = await (
                await conn.execute(
                    """SELECT *, (lease_until > clock_timestamp()) AS lease_valid
                       FROM runtime.runs
                       WHERE tenant_id=%s AND run_id=%s""",
                    (tenant_id, run_id),
                )
            ).fetchone()
            self._raise_if_stale(row, lease_owner, fencing_token)

    async def _assert_request_lease(self, req: ReserveOperationRequest) -> None:
        await self.assert_active_lease(
            tenant_id=req.tenant_id,
            run_id=req.run_id,
            lease_owner=req.lease_owner,
            fencing_token=req.fencing_token,
        )

    async def _lock_approval(
        self, conn: AsyncConnection[DictRow], req: ReserveOperationRequest
    ) -> Mapping[str, Any] | None:
        if req.approval_id:
            row = await (
                await conn.execute(
                    """SELECT * FROM runtime.approvals
                       WHERE tenant_id=%s AND approval_id=%s FOR UPDATE""",
                    (req.tenant_id, req.approval_id),
                )
            ).fetchone()
        else:
            row = await (
                await conn.execute(
                    """SELECT * FROM runtime.approvals
                       WHERE tenant_id=%s AND run_id=%s AND operation_id=%s
                         AND status='approved'
                       ORDER BY created_at DESC
                       LIMIT 1
                       FOR UPDATE""",
                    (req.tenant_id, req.run_id, req.operation_id),
                )
            ).fetchone()
        if row is None:
            return None
        # Evaluate expiry only after the row lock is held. Expressions in the
        # locking SELECT can retain the pre-wait clock_timestamp() snapshot.
        return await self._with_approval_expiry(conn, req.tenant_id, row)

    async def _with_approval_expiry(
        self,
        conn: AsyncConnection[DictRow],
        tenant_id: str,
        approval: Mapping[str, Any],
    ) -> dict[str, Any]:
        expiry = await (
            await conn.execute(
                """SELECT (expires_at > clock_timestamp()) AS not_expired
                   FROM runtime.approvals
                   WHERE tenant_id=%s AND approval_id=%s""",
                (tenant_id, approval["approval_id"]),
            )
        ).fetchone()
        locked = dict(approval)
        locked["not_expired"] = bool(expiry["not_expired"]) if expiry is not None else False
        return locked

    @staticmethod
    def _approval_mismatch(reason: str, approval_id: str | None) -> ApprovalMismatch:
        detail: dict[str, Any] = {"reason": reason}
        if approval_id is not None:
            detail["approval_id"] = approval_id
        return ApprovalMismatch("approval payload mismatch", detail=detail)

    def _validate_approval(
        self,
        approval: Mapping[str, Any] | None,
        req: ReserveOperationRequest,
        run_row: Mapping[str, Any],
    ) -> str:
        approval_id = None if approval is None else approval["approval_id"]
        if approval is None or approval["tenant_id"] != req.tenant_id:
            raise self._approval_mismatch("approval_not_found", req.approval_id or approval_id)
        if approval["status"] != "approved":
            raise self._approval_mismatch("approval_not_approved", approval["approval_id"])
        if not approval["not_expired"]:
            raise self._approval_mismatch("approval_expired", approval["approval_id"])
        if approval["run_id"] != req.run_id:
            raise self._approval_mismatch("run_id_mismatch", approval["approval_id"])
        if (
            approval["principal_id"] != req.principal_id
            or approval["principal_id"] != run_row["principal_id"]
        ):
            raise self._approval_mismatch("principal_mismatch", approval["approval_id"])
        if approval["tool_name"] != req.tool_name or approval["tool_version"] != req.tool_version:
            raise self._approval_mismatch("tool_mismatch", approval["approval_id"])
        if approval["target_resource"] != req.target_resource:
            raise self._approval_mismatch("target_resource_mismatch", approval["approval_id"])
        if approval["canonical_args_hash"] != req.canonical_args_hash:
            raise self._approval_mismatch("args_hash_mismatch", approval["approval_id"])
        if approval["operation_id"] != req.operation_id:
            raise self._approval_mismatch("operation_id_mismatch", approval["approval_id"])
        return approval["approval_id"]

    async def _remap_occupied_foreign_operation(
        self,
        conn: AsyncConnection[DictRow] | None,
        existing: OperationRecord,
        req: ReserveOperationRequest,
        run_row: Mapping[str, Any],
        *,
        approval: Mapping[str, Any] | None = None,
        approval_loaded: bool = False,
    ) -> ApprovalMismatch | None:
        # A foreign row occupying this operation_id must not outrank the current
        # run's approval binding. Consumed approvals stay consumed and the
        # original operation is reconciled; unconsumed approvals reapprove.
        if existing.run_id == req.run_id or not req.require_approval:
            return None
        if not approval_loaded:
            if conn is None:
                approval = await self._read_approval(req)
            else:
                approval = await self._lock_approval(conn, req)
        if approval is None or approval["run_id"] != req.run_id:
            return None
        if approval["status"] != "approved":
            return self._approval_mismatch("approval_not_approved", approval["approval_id"])
        try:
            self._validate_approval(approval, req, run_row)
        except ApprovalMismatch as exc:
            return exc
        return None

    async def _read_approval(self, req: ReserveOperationRequest) -> Mapping[str, Any] | None:
        async with self._conn() as conn:
            if req.approval_id:
                row = await (
                    await conn.execute(
                        """SELECT * FROM runtime.approvals
                           WHERE tenant_id=%s AND approval_id=%s""",
                        (req.tenant_id, req.approval_id),
                    )
                ).fetchone()
            else:
                row = await (
                    await conn.execute(
                        """SELECT * FROM runtime.approvals
                           WHERE tenant_id=%s AND run_id=%s AND operation_id=%s
                           ORDER BY created_at DESC
                           LIMIT 1""",
                        (req.tenant_id, req.run_id, req.operation_id),
                    )
                ).fetchone()
            if row is None:
                return None
            return await self._with_approval_expiry(conn, req.tenant_id, row)

    async def _consume_approval(
        self, conn: AsyncConnection[DictRow], req: ReserveOperationRequest, approval_id: str
    ) -> None:
        cur = await conn.execute(
            """UPDATE runtime.approvals
                  SET status = 'consumed', updated_at = clock_timestamp()
                WHERE tenant_id = %s AND approval_id = %s AND run_id = %s
                  AND status = 'approved' AND expires_at > clock_timestamp()""",
            (req.tenant_id, approval_id, req.run_id),
        )
        if cur.rowcount != 1:
            current = await (
                await conn.execute(
                    """SELECT status, (expires_at > clock_timestamp()) AS not_expired
                       FROM runtime.approvals
                       WHERE tenant_id=%s AND approval_id=%s""",
                    (req.tenant_id, approval_id),
                )
            ).fetchone()
            if (
                current is not None
                and current["status"] == "approved"
                and not current["not_expired"]
            ):
                raise self._approval_mismatch("approval_expired", approval_id)
            raise self._approval_mismatch("approval_cas_failed", approval_id)

    async def _insert_in_flight(
        self,
        conn: AsyncConnection[DictRow],
        req: ReserveOperationRequest,
        consumed_approval_id: str | None,
    ) -> OperationRecord:
        row = await (
            await conn.execute(
                """INSERT INTO runtime.operation_ledger(
                       tenant_id, operation_id, run_id, logical_step, tool_name, tool_version,
                       target_resource, canonical_args_hash, approval_id, fencing_token, status
                   ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'in_flight')
                   RETURNING *""",
                (
                    req.tenant_id,
                    req.operation_id,
                    req.run_id,
                    req.logical_step,
                    req.tool_name,
                    req.tool_version,
                    req.target_resource,
                    req.canonical_args_hash,
                    consumed_approval_id,
                    req.fencing_token,
                ),
            )
        ).fetchone()
        assert row is not None
        return self._record_from_row(row)

    async def _reserve_in_tx(
        self, conn: AsyncConnection[DictRow], req: ReserveOperationRequest
    ) -> ReserveOperationResult:
        # Lock order is always Run, then approval (when required), then ledger.
        # Occupied-id remap must not take the ledger row before the approval
        # row. Re-check the live lease with clock_timestamp() after any wait
        # and immediately before consuming, inserting, or returning a decision.
        run_row = self._raise_if_stale(
            await self._lock_run(conn, req.tenant_id, req.run_id, exclusive=False),
            req.lease_owner,
            req.fencing_token,
        )
        consumed_approval_id = None
        approval = None
        approval_loaded = False
        if req.require_approval:
            approval = await self._lock_approval(conn, req)
            approval_loaded = True
            run_row = await self._revalidate_lease(
                conn, req.tenant_id, req.run_id, req.lease_owner, req.fencing_token
            )
        existing = await self._locked_operation(conn, req.tenant_id, req.operation_id)
        run_row = await self._revalidate_lease(
            conn, req.tenant_id, req.run_id, req.lease_owner, req.fencing_token
        )
        # Ledger FOR UPDATE can wait until the approval expires. Re-check
        # clock_timestamp() after that wait before remapping or validating.
        if approval_loaded and approval is not None:
            approval = await self._with_approval_expiry(conn, req.tenant_id, approval)
        if existing is not None:
            remapped = await self._remap_occupied_foreign_operation(
                conn,
                existing,
                req,
                run_row,
                approval=approval,
                approval_loaded=approval_loaded,
            )
            if remapped is not None:
                raise remapped
            return self._existing_result(existing, req)
        if req.require_approval:
            consumed_approval_id = self._validate_approval(approval, req, run_row)
            await self._revalidate_lease(
                conn, req.tenant_id, req.run_id, req.lease_owner, req.fencing_token
            )
            await self._consume_approval(conn, req, consumed_approval_id)
        await self._revalidate_lease(
            conn, req.tenant_id, req.run_id, req.lease_owner, req.fencing_token
        )
        inserted = await self._insert_in_flight(conn, req, consumed_approval_id)
        # Unique-index waits happen on INSERT. Re-check the live lease with
        # clock_timestamp() after that wait and before COMMIT.
        await self._revalidate_lease(
            conn, req.tenant_id, req.run_id, req.lease_owner, req.fencing_token
        )
        return ReserveOperationResult(
            ReserveDecision.NEW, inserted, consumed_approval_id=consumed_approval_id
        )

    async def reserve_once(self, req: ReserveOperationRequest) -> ReserveOperationResult:
        self._require_writable()
        unique_violation = False
        result: ReserveOperationResult | None = None
        async with self._conn() as conn:
            try:
                async with conn.transaction():
                    result = await self._reserve_in_tx(conn, req)
            except UniqueViolation:
                unique_violation = True
        if unique_violation:
            # The re-query SELECT can wait on a table lock until the lease
            # expires. Re-check clock_timestamp() after that wait and before
            # deciding REUSE / RECONCILE / ApprovalMismatch / VersionConflict.
            existing = await self.get_operation(req.tenant_id, req.operation_id)
            await self._assert_request_lease(req)
            if existing is not None:
                run_row = {"principal_id": req.principal_id}
                remapped = await self._remap_occupied_foreign_operation(
                    None, existing, req, run_row
                )
                # Approval read can wait on a table lock until the lease
                # expires. Recheck after that wait on every conflict path.
                await self._assert_request_lease(req)
                if remapped is not None:
                    raise remapped
                return self._existing_result(existing, req)
            raise VersionConflict(
                "logical_step already reserved",
                detail={"run_id": req.run_id, "logical_step": req.logical_step},
            )
        assert result is not None
        return result

    async def update_status(
        self,
        *,
        tenant_id: str,
        operation_id: str,
        lease_owner: str,
        fencing_token: int,
        expected_statuses: tuple[str, ...],
        next_status: Literal["in_flight", "succeeded", "failed", "unknown", "manual_review"],
        provider_ref: str | None = None,
        result_payload: Mapping[str, Any] | None = None,
    ) -> OperationRecord:
        self._require_writable()
        async with self._conn() as conn:
            async with conn.transaction():
                peeked = await self._peek_operation(conn, tenant_id, operation_id)
                if peeked is None:
                    raise VersionConflict(
                        "operation status conflict",
                        detail={"operation_id": operation_id},
                    )
                run_row = await self._lock_run(conn, tenant_id, peeked["run_id"], exclusive=True)
                self._raise_if_stale(run_row, lease_owner, fencing_token)
                current = await (
                    await conn.execute(
                        """SELECT * FROM runtime.operation_ledger
                           WHERE tenant_id=%s AND operation_id=%s FOR UPDATE""",
                        (tenant_id, operation_id),
                    )
                ).fetchone()
                if current is None:
                    raise VersionConflict(
                        "operation status conflict",
                        detail={"operation_id": operation_id},
                    )
                await self._revalidate_lease(
                    conn, tenant_id, current["run_id"], lease_owner, fencing_token
                )
                updated = await (
                    await conn.execute(
                        """UPDATE runtime.operation_ledger
                              SET status=%s,
                                  fencing_token=%s,
                                  provider_ref=COALESCE(%s, provider_ref),
                                  result_payload=COALESCE(%s, result_payload),
                                  updated_at=clock_timestamp()
                            WHERE tenant_id=%s AND operation_id=%s
                              AND status = ANY(%s)
                              AND fencing_token <= %s
                            RETURNING *""",
                        (
                            next_status,
                            fencing_token,
                            provider_ref,
                            Jsonb(dict(result_payload)) if result_payload is not None else None,
                            tenant_id,
                            operation_id,
                            list(expected_statuses),
                            fencing_token,
                        ),
                    )
                ).fetchone()
                # UPDATE can wait on a table lock until the lease expires.
                # Re-check clock_timestamp() after the write and before COMMIT.
                await self._revalidate_lease(
                    conn, tenant_id, current["run_id"], lease_owner, fencing_token
                )
                if updated is None:
                    raise VersionConflict(
                        "operation status conflict",
                        detail={"operation_id": operation_id},
                    )
                return self._record_from_row(updated)
