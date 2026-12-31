from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal

from nexa.contracts.control import SceneReleaseRecord, SceneReleaseStatus
from nexa.contracts.errors import ActiveReferencesError, ResourceNotFoundError, VersionConflict
from nexa.contracts.ports.control import AuditLogPort, ControlStorePort, PolicyEnginePort
from nexa.contracts.ports.runstore import RunStorePort
from nexa.contracts.run import canonical_digest, validate_json_input
from nexa.contracts.security import SecurityContext

from ._auth import authorize_admin, require_id, utc_now, write_audit

_AUTH_ACTION = "admin:access"
_AUTH_RESOURCE = "api:admin"


class ReleaseService:
    def __init__(
        self,
        control_store: ControlStorePort,
        run_store: RunStorePort,
        policy_engine: PolicyEnginePort,
        audit_log: AuditLogPort,
    ) -> None:
        self._control_store = control_store
        self._run_store = run_store
        self._policy_engine = policy_engine
        self._audit_log = audit_log

    def _attrs(
        self, ctx: SecurityContext, scene_id: str, scene_version: str, operation: str
    ) -> dict[str, Any]:
        return {
            "target_tenant_id": ctx.tenant_id,
            "scene_id": scene_id,
            "scene_version": scene_version,
            "operation": operation,
        }

    async def _authorize(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str,
        scene_version: str,
        operation: str,
        audit_action: str,
        target: str,
    ) -> SecurityContext:
        return await authorize_admin(
            self._control_store,
            self._policy_engine,
            self._audit_log,
            ctx,
            action=_AUTH_ACTION,
            resource=_AUTH_RESOURCE,
            attrs=self._attrs(ctx, scene_id, scene_version, operation),
            audit_action=audit_action,
            target=target,
        )

    async def publish_release(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str,
        scene_version: str,
        manifest: Mapping[str, Any],
        status: Literal["draft", "active"] = "active",
    ) -> SceneReleaseRecord:
        target = f"scene:{scene_id}@{scene_version}"
        await self._authorize(
            ctx,
            scene_id=scene_id,
            scene_version=scene_version,
            operation="publish",
            audit_action="release:publish",
            target=target,
        )
        require_id(scene_id, "scene_id")
        require_id(scene_version, "scene_version")
        if status not in ("draft", "active"):
            raise ValueError("publish status must be draft or active")
        if not isinstance(manifest, Mapping):
            raise ValueError("manifest must be a JSON object")
        validate_json_input(manifest)
        existing = await self._control_store.get_scene_release(
            ctx.tenant_id, scene_id, scene_version
        )
        now = utc_now()
        created_at = now
        if existing is not None:
            if existing.status == "retired":
                await write_audit(
                    self._audit_log,
                    ctx,
                    action="release:publish",
                    target=target,
                    result="denied",
                    payload={"reason": "retired_release"},
                )
                raise VersionConflict("retired scene release cannot be overwritten")
            if existing.status in {"active", "retiring"}:
                if canonical_digest(existing.manifest) != canonical_digest(manifest):
                    await write_audit(
                        self._audit_log,
                        ctx,
                        action="release:publish",
                        target=target,
                        result="denied",
                        payload={"reason": "manifest_immutable"},
                    )
                    raise VersionConflict("published scene release manifest is immutable")
                if existing.status == "retiring" and status == "draft":
                    await write_audit(
                        self._audit_log,
                        ctx,
                        action="release:publish",
                        target=target,
                        result="denied",
                        payload={"reason": "retiring_cannot_draft"},
                    )
                    raise VersionConflict("retiring scene release cannot return to draft")
            created_at = existing.created_at
        record = await self._control_store.upsert_scene_release(
            SceneReleaseRecord(
                tenant_id=ctx.tenant_id,
                scene_id=scene_id,
                scene_version=scene_version,
                manifest=dict(manifest),
                status=status,
                created_at=created_at,
                updated_at=now,
            )
        )
        await write_audit(
            self._audit_log,
            ctx,
            action="release:publish",
            target=target,
            result="ok",
            payload={"status": record.status},
        )
        return record

    async def activate_release(
        self, ctx: SecurityContext, *, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord:
        target = f"scene:{scene_id}@{scene_version}"
        await self._authorize(
            ctx,
            scene_id=scene_id,
            scene_version=scene_version,
            operation="activate",
            audit_action="release:activate",
            target=target,
        )
        require_id(scene_id, "scene_id")
        require_id(scene_version, "scene_version")
        existing = await self._control_store.get_scene_release(
            ctx.tenant_id, scene_id, scene_version
        )
        if existing is None:
            raise ResourceNotFoundError("scene release not found")
        if existing.status == "retired":
            await write_audit(
                self._audit_log,
                ctx,
                action="release:activate",
                target=target,
                result="denied",
                payload={"reason": "retired_release"},
            )
            raise VersionConflict("retired scene release cannot be activated")
        updated = await self._control_store.update_scene_release_status(
            ctx.tenant_id, scene_id, scene_version, "active", updated_at=utc_now()
        )
        if updated is None:
            raise ResourceNotFoundError("scene release not found")
        await write_audit(
            self._audit_log,
            ctx,
            action="release:activate",
            target=target,
            result="ok",
            payload={"status": updated.status},
        )
        return updated

    async def retire_release(
        self, ctx: SecurityContext, *, scene_id: str, scene_version: str, force: bool = False
    ) -> SceneReleaseRecord:
        target = f"scene:{scene_id}@{scene_version}"
        await self._authorize(
            ctx,
            scene_id=scene_id,
            scene_version=scene_version,
            operation="retire",
            audit_action="release:retire",
            target=target,
        )
        require_id(scene_id, "scene_id")
        require_id(scene_version, "scene_version")
        existing = await self._control_store.get_scene_release(
            ctx.tenant_id, scene_id, scene_version
        )
        if existing is None:
            raise ResourceNotFoundError("scene release not found")
        if existing.status == "retired":
            await write_audit(
                self._audit_log,
                ctx,
                action="release:retire",
                target=target,
                result="ok",
                payload={"new_status": "retired", "idempotent": True, "force": force},
            )
            return existing
        active_refs = await self._run_store.count_active_snapshot_refs(
            ctx.tenant_id, "scene", scene_id, scene_version
        )
        if active_refs > 0 and not force:
            await write_audit(
                self._audit_log,
                ctx,
                action="release:retire",
                target=target,
                result="denied",
                payload={
                    "reason": "active_references_exist",
                    "active_refs": active_refs,
                    "force": False,
                },
            )
            raise ActiveReferencesError("active snapshot references exist")
        new_status: SceneReleaseStatus = "retiring" if active_refs > 0 else "retired"
        updated = await self._control_store.update_scene_release_status(
            ctx.tenant_id, scene_id, scene_version, new_status, updated_at=utc_now()
        )
        if updated is None:
            raise ResourceNotFoundError("scene release not found")
        await write_audit(
            self._audit_log,
            ctx,
            action="release:retire",
            target=target,
            result="ok",
            payload={"new_status": new_status, "active_refs": active_refs, "force": force},
        )
        return updated

    async def get_release(
        self, ctx: SecurityContext, *, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord | None:
        target = f"scene:{scene_id}@{scene_version}"
        await self._authorize(
            ctx,
            scene_id=scene_id,
            scene_version=scene_version,
            operation="get",
            audit_action="release:get",
            target=target,
        )
        return await self._control_store.get_scene_release(ctx.tenant_id, scene_id, scene_version)

    async def list_releases(
        self,
        ctx: SecurityContext,
        *,
        scene_id: str | None = None,
        status: SceneReleaseStatus | None = None,
    ) -> tuple[SceneReleaseRecord, ...]:
        await self._authorize(
            ctx,
            scene_id=scene_id or "*",
            scene_version="*",
            operation="list",
            audit_action="release:list",
            target=f"scene:{scene_id or '*'}",
        )
        return await self._control_store.list_scene_releases(ctx.tenant_id, scene_id, status=status)
