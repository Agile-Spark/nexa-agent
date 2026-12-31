from __future__ import annotations

from typing import Literal

from nexa.contracts.control import KBIndexStatus, KBIndexVersionRecord, KBRecord
from nexa.contracts.errors import ActiveReferencesError, ResourceNotFoundError, VersionConflict
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.security import SecurityContext

from ._auth import authorize_admin, require_id, utc_now, write_audit


class KBService:
    def __init__(
        self,
        control_store: ControlStorePort,
        run_store: RunStorePort,
        policy_engine: PolicyEnginePort,
        audit_log: AuditLogPort,
        *,
        default_kb_id: str | None = None,
    ) -> None:
        self._control_store = control_store
        self._run_store = run_store
        self._policy_engine = policy_engine
        self._audit_log = audit_log
        self._default_kb_id = default_kb_id

    def _alias_ref_keys(self, kb_id: str) -> tuple[str, ...]:
        if self._default_kb_id is not None and kb_id == self._default_kb_id and kb_id != "default":
            return ("default",)
        return ()

    async def _authorize(
        self,
        ctx: SecurityContext,
        *,
        kb_id: str,
        operation: str,
        write: bool,
        audit_action: str,
        target: str,
    ) -> SecurityContext:
        return await authorize_admin(
            self._control_store,
            self._policy_engine,
            self._audit_log,
            ctx,
            action="kb:write" if write else "kb:read",
            resource=f"kb:{kb_id}",
            attrs={
                "target_tenant_id": ctx.tenant_id,
                "kb_id": kb_id,
                "operation": operation,
            },
            audit_action=audit_action,
            target=target,
        )

    async def register_kb(
        self,
        ctx: SecurityContext,
        *,
        kb_id: str,
        name: str,
        active_index_version: str | None = None,
    ) -> KBRecord:
        target = f"kb:{kb_id}"
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="register",
            write=True,
            audit_action="kb:register",
            target=target,
        )
        require_id(kb_id, "kb_id")
        require_id(name, "name")
        existing = await self._control_store.get_kb(ctx.tenant_id, kb_id)
        now = utc_now()
        pointer = active_index_version
        created_at = now
        if existing is not None:
            created_at = existing.created_at
            if active_index_version is None:
                pointer = existing.active_index_version
        if pointer is not None:
            require_id(pointer, "active_index_version")
            version = await self._control_store.get_kb_index_version(ctx.tenant_id, kb_id, pointer)
            if version is None:
                raise ResourceNotFoundError("kb index version not found")
        record = await self._control_store.upsert_kb(
            KBRecord(
                tenant_id=ctx.tenant_id,
                kb_id=kb_id,
                name=name,
                active_index_version=pointer,
                created_at=created_at,
                updated_at=now,
            )
        )
        await write_audit(
            self._audit_log,
            ctx,
            action="kb:register",
            target=target,
            result="ok",
            payload={"name": name, "active_index_version": record.active_index_version},
        )
        return record

    async def register_index_version(
        self,
        ctx: SecurityContext,
        *,
        kb_id: str,
        index_version: str,
        embedding_model: str,
        dim: int,
        status: Literal["building", "active"] = "building",
    ) -> KBIndexVersionRecord:
        target = f"kb:{kb_id}@{index_version}"
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="register_index_version",
            write=True,
            audit_action="kb:register_index_version",
            target=target,
        )
        require_id(kb_id, "kb_id")
        require_id(index_version, "index_version")
        require_id(embedding_model, "embedding_model")
        if dim <= 0:
            raise ValueError("dim must be positive")
        if status not in ("building", "active"):
            raise ValueError("index status must be building or active")
        kb = await self._control_store.get_kb(ctx.tenant_id, kb_id)
        if kb is None:
            raise ResourceNotFoundError("kb not found")
        existing = await self._control_store.get_kb_index_version(
            ctx.tenant_id, kb_id, index_version
        )
        now = utc_now()
        created_at = now
        if existing is not None:
            if existing.status == "retired":
                await write_audit(
                    self._audit_log,
                    ctx,
                    action="kb:register_index_version",
                    target=target,
                    result="denied",
                    payload={"reason": "retired_index_version"},
                )
                raise VersionConflict("retired kb index version cannot be overwritten")
            created_at = existing.created_at
        record = await self._control_store.upsert_kb_index_version(
            KBIndexVersionRecord(
                tenant_id=ctx.tenant_id,
                kb_id=kb_id,
                index_version=index_version,
                embedding_model=embedding_model,
                dim=dim,
                status=status,
                created_at=created_at,
                updated_at=now,
            )
        )
        await write_audit(
            self._audit_log,
            ctx,
            action="kb:register_index_version",
            target=target,
            result="ok",
            payload={"status": record.status, "dim": dim},
        )
        return record

    async def activate_index_version(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str
    ) -> KBIndexVersionRecord:
        target = f"kb:{kb_id}@{index_version}"
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="activate_index_version",
            write=True,
            audit_action="kb:activate_index_version",
            target=target,
        )
        kb = await self._control_store.get_kb(ctx.tenant_id, kb_id)
        if kb is None:
            raise ResourceNotFoundError("kb not found")
        existing = await self._control_store.get_kb_index_version(
            ctx.tenant_id, kb_id, index_version
        )
        if existing is None:
            raise ResourceNotFoundError("kb index version not found")
        if existing.status in {"retired", "retiring"}:
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:activate_index_version",
                target=target,
                result="denied",
                payload={"reason": "invalid_status", "status": existing.status},
            )
            raise VersionConflict("kb index version cannot be activated")
        updated = await self._control_store.update_kb_index_version_status(
            ctx.tenant_id, kb_id, index_version, "active", updated_at=utc_now()
        )
        if updated is None:
            raise ResourceNotFoundError("kb index version not found")
        await write_audit(
            self._audit_log,
            ctx,
            action="kb:activate_index_version",
            target=target,
            result="ok",
            payload={"status": updated.status},
        )
        return updated

    async def switch_active_index(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str
    ) -> KBRecord:
        target = f"kb:{kb_id}"
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="switch_active_index",
            write=True,
            audit_action="kb:switch_active_index",
            target=target,
        )
        kb = await self._control_store.get_kb(ctx.tenant_id, kb_id)
        if kb is None:
            raise ResourceNotFoundError("kb not found")
        version = await self._control_store.get_kb_index_version(
            ctx.tenant_id, kb_id, index_version
        )
        if version is None:
            raise ResourceNotFoundError("kb index version not found")
        if version.status != "active":
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:switch_active_index",
                target=target,
                result="denied",
                payload={"reason": "index_not_active", "status": version.status},
            )
            raise VersionConflict("only an active index version can become the kb pointer")
        previous = kb.active_index_version
        updated = await self._control_store.set_kb_active_index_version(
            ctx.tenant_id, kb_id, index_version, updated_at=utc_now()
        )
        if updated is None:
            raise ResourceNotFoundError("kb not found")
        await write_audit(
            self._audit_log,
            ctx,
            action="kb:switch_active_index",
            target=target,
            result="ok",
            payload={
                "previous_index_version": previous,
                "active_index_version": updated.active_index_version,
            },
        )
        return updated

    async def retire_index_version(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str, force: bool = False
    ) -> KBIndexVersionRecord:
        target = f"kb:{kb_id}@{index_version}"
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="retire_index_version",
            write=True,
            audit_action="kb:retire_index_version",
            target=target,
        )
        kb = await self._control_store.get_kb(ctx.tenant_id, kb_id)
        if kb is None:
            raise ResourceNotFoundError("kb not found")
        existing = await self._control_store.get_kb_index_version(
            ctx.tenant_id, kb_id, index_version
        )
        if existing is None:
            raise ResourceNotFoundError("kb index version not found")
        if kb.active_index_version == index_version:
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:retire_index_version",
                target=target,
                result="denied",
                payload={"reason": "active_index_pointer"},
            )
            raise VersionConflict("cannot retire the current active index version")
        if existing.status == "retired":
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:retire_index_version",
                target=target,
                result="ok",
                payload={"new_status": "retired", "idempotent": True, "force": force},
            )
            return existing
        active_refs = await self._run_store.count_active_snapshot_refs(
            ctx.tenant_id,
            "index",
            kb_id,
            index_version,
            alias_ref_keys=self._alias_ref_keys(kb_id),
        )
        if active_refs > 0 and not force:
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:retire_index_version",
                target=target,
                result="denied",
                payload={
                    "reason": "active_references_exist",
                    "active_refs": active_refs,
                    "force": False,
                },
            )
            raise ActiveReferencesError("active snapshot references exist")
        new_status: KBIndexStatus = "retiring" if active_refs > 0 else "retired"
        updated = await self._control_store.update_kb_index_version_status(
            ctx.tenant_id, kb_id, index_version, new_status, updated_at=utc_now()
        )
        if updated is None:
            raise ResourceNotFoundError("kb index version not found")
        await write_audit(
            self._audit_log,
            ctx,
            action="kb:retire_index_version",
            target=target,
            result="ok",
            payload={"new_status": new_status, "active_refs": active_refs, "force": force},
        )
        return updated

    async def get_kb(self, ctx: SecurityContext, *, kb_id: str) -> KBRecord | None:
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="get",
            write=False,
            audit_action="kb:get",
            target=f"kb:{kb_id}",
        )
        return await self._control_store.get_kb(ctx.tenant_id, kb_id)

    async def list_index_versions(
        self, ctx: SecurityContext, *, kb_id: str, status: KBIndexStatus | None = None
    ) -> tuple[KBIndexVersionRecord, ...]:
        await self._authorize(
            ctx,
            kb_id=kb_id,
            operation="list_index_versions",
            write=False,
            audit_action="kb:list_index_versions",
            target=f"kb:{kb_id}",
        )
        return await self._control_store.list_kb_index_versions(ctx.tenant_id, kb_id, status=status)
