from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal

from nexa.contracts.control import KBIndexStatus, KBIndexVersionRecord, KBRecord
from nexa.contracts.errors import ActiveReferencesError, ResourceNotFoundError, VersionConflict
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.security import SecurityContext

from ._auth import (
    authorize_admin,
    persist_denied_audit,
    require_id,
    run_admin_write,
    utc_now,
    write_audit,
)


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
        store: ControlStorePort,
        ctx: SecurityContext,
        *,
        kb_id: str,
        operation: str,
        write: bool,
        audit_action: str,
        target: str,
    ) -> SecurityContext:
        return await authorize_admin(
            store,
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

    async def _deny(
        self,
        store: ControlStorePort,
        ctx: SecurityContext,
        *,
        action: str,
        target: str,
        payload: Mapping[str, Any],
        error: Exception,
    ) -> None:
        await persist_denied_audit(
            self._audit_log,
            ctx,
            action=action,
            target=target,
            payload=payload,
        )
        raise error

    async def _require_active_pointer(
        self,
        store: ControlStorePort,
        ctx: SecurityContext,
        kb_id: str,
        index_version: str,
        *,
        action: str,
        target: str,
    ) -> KBIndexVersionRecord:
        version = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
        if version is None:
            raise ResourceNotFoundError("kb index version not found")
        if version.status != "active":
            await self._deny(
                store,
                ctx,
                action=action,
                target=target,
                payload={"reason": "index_not_active", "status": version.status},
                error=VersionConflict("only an active index version can become the kb pointer"),
            )
        return version

    async def register_kb(
        self,
        ctx: SecurityContext,
        *,
        kb_id: str,
        name: str,
        active_index_version: str | None = None,
    ) -> KBRecord:
        async def body(store: ControlStorePort) -> KBRecord:
            target = f"kb:{kb_id}"
            await self._authorize(
                store,
                ctx,
                kb_id=kb_id,
                operation="register",
                write=True,
                audit_action="kb:register",
                target=target,
            )
            require_id(kb_id, "kb_id")
            require_id(name, "name")
            existing = await store.get_kb(ctx.tenant_id, kb_id)
            now = utc_now()
            pointer = active_index_version
            created_at = now
            if existing is not None:
                created_at = existing.created_at
                if active_index_version is None:
                    pointer = existing.active_index_version
            if pointer is not None:
                require_id(pointer, "active_index_version")
                await self._require_active_pointer(
                    store,
                    ctx,
                    kb_id,
                    pointer,
                    action="kb:register",
                    target=target,
                )
            if now < created_at:
                now = created_at
            record = await store.upsert_kb(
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

        return await run_admin_write(self._control_store, ctx.tenant_id, body)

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
        async def body(store: ControlStorePort) -> KBIndexVersionRecord:
            target = f"kb:{kb_id}@{index_version}"
            await self._authorize(
                store,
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
            kb = await store.get_kb(ctx.tenant_id, kb_id)
            if kb is None:
                raise ResourceNotFoundError("kb not found")
            existing = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
            now = utc_now()
            created_at = now
            if existing is not None:
                if existing.status in {"retired", "retiring"}:
                    await self._deny(
                        store,
                        ctx,
                        action="kb:register_index_version",
                        target=target,
                        payload={"reason": "invalid_status", "status": existing.status},
                        error=VersionConflict(
                            "retired or retiring kb index version cannot be overwritten"
                        ),
                    )
                if existing.status == "active" and (
                    status != "active"
                    or existing.embedding_model != embedding_model
                    or existing.dim != dim
                ):
                    await self._deny(
                        store,
                        ctx,
                        action="kb:register_index_version",
                        target=target,
                        payload={"reason": "active_index_immutable", "status": existing.status},
                        error=VersionConflict("active kb index version is immutable"),
                    )
                if kb.active_index_version == index_version and (
                    status != "active"
                    or existing.embedding_model != embedding_model
                    or existing.dim != dim
                ):
                    await self._deny(
                        store,
                        ctx,
                        action="kb:register_index_version",
                        target=target,
                        payload={"reason": "active_index_pointer"},
                        error=VersionConflict("cannot rewrite the current active index version"),
                    )
                created_at = existing.created_at
            if now < created_at:
                now = created_at
            record = await store.upsert_kb_index_version(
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

        return await run_admin_write(self._control_store, ctx.tenant_id, body)

    async def activate_index_version(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str
    ) -> KBIndexVersionRecord:
        async def body(store: ControlStorePort) -> KBIndexVersionRecord:
            target = f"kb:{kb_id}@{index_version}"
            await self._authorize(
                store,
                ctx,
                kb_id=kb_id,
                operation="activate_index_version",
                write=True,
                audit_action="kb:activate_index_version",
                target=target,
            )
            kb = await store.get_kb(ctx.tenant_id, kb_id)
            if kb is None:
                raise ResourceNotFoundError("kb not found")
            existing = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
            if existing is None:
                raise ResourceNotFoundError("kb index version not found")
            if existing.status in {"retired", "retiring"}:
                await self._deny(
                    store,
                    ctx,
                    action="kb:activate_index_version",
                    target=target,
                    payload={"reason": "invalid_status", "status": existing.status},
                    error=VersionConflict("kb index version cannot be activated"),
                )
            updated = await store.update_kb_index_version_status(
                ctx.tenant_id, kb_id, index_version, "active", updated_at=utc_now()
            )
            if updated is None:
                current = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
                if current is None:
                    raise ResourceNotFoundError("kb index version not found")
                await self._deny(
                    store,
                    ctx,
                    action="kb:activate_index_version",
                    target=target,
                    payload={"reason": "invalid_status", "status": current.status},
                    error=VersionConflict("kb index version cannot be activated"),
                )
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:activate_index_version",
                target=target,
                result="ok",
                payload={"status": updated.status},
            )
            return updated

        return await run_admin_write(self._control_store, ctx.tenant_id, body)

    async def switch_active_index(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str
    ) -> KBRecord:
        async def body(store: ControlStorePort) -> KBRecord:
            target = f"kb:{kb_id}"
            await self._authorize(
                store,
                ctx,
                kb_id=kb_id,
                operation="switch_active_index",
                write=True,
                audit_action="kb:switch_active_index",
                target=target,
            )
            kb = await store.get_kb(ctx.tenant_id, kb_id)
            if kb is None:
                raise ResourceNotFoundError("kb not found")
            version = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
            if version is None:
                raise ResourceNotFoundError("kb index version not found")
            if version.status != "active":
                await self._deny(
                    store,
                    ctx,
                    action="kb:switch_active_index",
                    target=target,
                    payload={"reason": "index_not_active", "status": version.status},
                    error=VersionConflict("only an active index version can become the kb pointer"),
                )
            previous = kb.active_index_version
            updated = await store.set_kb_active_index_version(
                ctx.tenant_id, kb_id, index_version, updated_at=utc_now()
            )
            if updated is None:
                current = await store.get_kb(ctx.tenant_id, kb_id)
                if current is None:
                    raise ResourceNotFoundError("kb not found")
                raise VersionConflict("only an active index version can become the kb pointer")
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

        return await run_admin_write(self._control_store, ctx.tenant_id, body)

    async def retire_index_version(
        self, ctx: SecurityContext, *, kb_id: str, index_version: str, force: bool = False
    ) -> KBIndexVersionRecord:
        async def body(store: ControlStorePort) -> KBIndexVersionRecord:
            target = f"kb:{kb_id}@{index_version}"
            await self._authorize(
                store,
                ctx,
                kb_id=kb_id,
                operation="retire_index_version",
                write=True,
                audit_action="kb:retire_index_version",
                target=target,
            )
            kb = await store.get_kb(ctx.tenant_id, kb_id)
            if kb is None:
                raise ResourceNotFoundError("kb not found")
            existing = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
            if existing is None:
                raise ResourceNotFoundError("kb index version not found")
            if kb.active_index_version == index_version:
                await self._deny(
                    store,
                    ctx,
                    action="kb:retire_index_version",
                    target=target,
                    payload={"reason": "active_index_pointer"},
                    error=VersionConflict("cannot retire the current active index version"),
                )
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
                await self._deny(
                    store,
                    ctx,
                    action="kb:retire_index_version",
                    target=target,
                    payload={
                        "reason": "active_references_exist",
                        "active_refs": active_refs,
                        "force": False,
                    },
                    error=ActiveReferencesError("active snapshot references exist"),
                )
            new_status: KBIndexStatus = "retiring" if active_refs > 0 else "retired"
            updated = await store.update_kb_index_version_status(
                ctx.tenant_id, kb_id, index_version, new_status, updated_at=utc_now()
            )
            if updated is None:
                current_kb = await store.get_kb(ctx.tenant_id, kb_id)
                current = await store.get_kb_index_version(ctx.tenant_id, kb_id, index_version)
                if current_kb is None or current is None:
                    raise ResourceNotFoundError("kb index version not found")
                if current_kb.active_index_version == index_version:
                    await self._deny(
                        store,
                        ctx,
                        action="kb:retire_index_version",
                        target=target,
                        payload={"reason": "active_index_pointer"},
                        error=VersionConflict("cannot retire the current active index version"),
                    )
                raise VersionConflict("kb index version status changed concurrently")
            await write_audit(
                self._audit_log,
                ctx,
                action="kb:retire_index_version",
                target=target,
                result="ok",
                payload={"new_status": new_status, "active_refs": active_refs, "force": force},
            )
            return updated

        return await run_admin_write(self._control_store, ctx.tenant_id, body)

    async def get_kb(self, ctx: SecurityContext, *, kb_id: str) -> KBRecord | None:
        await self._authorize(
            self._control_store,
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
            self._control_store,
            ctx,
            kb_id=kb_id,
            operation="list_index_versions",
            write=False,
            audit_action="kb:list_index_versions",
            target=f"kb:{kb_id}",
        )
        return await self._control_store.list_kb_index_versions(ctx.tenant_id, kb_id, status=status)
