from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from nexa.contracts.control import KBIndexVersionRecord, KBRecord, SceneReleaseRecord
from nexa.contracts.errors import ActiveReferencesError, AuthorizationError, VersionConflict
from nexa.contracts.security import PrincipalKind, PrincipalRecord, SecurityContext
from nexa.l2_application.admin import KBService, ReleaseService


def _now() -> datetime:
    return datetime.now(UTC)


def _ctx(
    *,
    principal_id: str = "admin",
    roles: frozenset[str] | None = None,
    scopes: frozenset[str] | None = None,
    allowed_kb_ids: frozenset[str] | None = None,
) -> SecurityContext:
    now = _now()
    return SecurityContext(
        "tenant",
        principal_id,
        principal_id,
        roles or frozenset({"admin"}),
        scopes or frozenset(),
        allowed_kb_ids or frozenset({"kb", "company-policy"}),
        "req",
        now,
        now + timedelta(hours=1),
    )


def _principal(
    principal_id: str,
    *,
    roles: frozenset[str],
    status: str = "active",
    allowed_kb_ids: frozenset[str] | None = None,
) -> PrincipalRecord:
    now = _now()
    return PrincipalRecord(
        "tenant",
        principal_id,
        PrincipalKind.USER,
        principal_id,
        principal_id,
        "hash",
        roles,
        frozenset(),
        allowed_kb_ids or frozenset(),
        {},
        status,
        now,
        now,
    )


class MemoryAudit:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    async def append(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None:
        self.events.append(dict(event))

    async def persist(self, ctx: SecurityContext | None, event: Mapping[str, Any]) -> None:
        self.events.append(dict(event))


class MemoryPolicy:
    async def authorize(
        self,
        ctx: SecurityContext,
        action: str,
        resource: str,
        attrs: Mapping[str, Any] | None = None,
    ) -> bool:
        if "admin" not in ctx.roles:
            return False
        if action == "admin:access":
            return resource == "api:admin"
        if action in {"kb:write", "kb:read"}:
            kb_id = (attrs or {}).get("kb_id")
            return resource == f"kb:{kb_id}"
        return False


class MemoryControl:
    def __init__(self, audit: MemoryAudit | None = None) -> None:
        self.audit = audit if audit is not None else MemoryAudit()
        self.principals: dict[tuple[str, str], PrincipalRecord] = {
            ("tenant", "admin"): _principal("admin", roles=frozenset({"admin"})),
            ("tenant", "employee"): _principal("employee", roles=frozenset({"employee"})),
            ("tenant", "disabled"): _principal(
                "disabled", roles=frozenset({"admin"}), status="disabled"
            ),
        }
        self.releases: dict[tuple[str, str, str], SceneReleaseRecord] = {}
        self.kbs: dict[tuple[str, str], KBRecord] = {}
        self.indexes: dict[tuple[str, str, str], KBIndexVersionRecord] = {}

    async def run_in_control_write(self, tenant_id: str, fn):
        return await fn(self)

    async def append_audit(self, ctx, event) -> None:
        await self.audit.append(ctx, event)

    async def persist_audit(self, ctx, event) -> None:
        await self.audit.append(ctx, event)

    async def get_principal(self, tenant_id: str, principal_id: str) -> PrincipalRecord | None:
        return self.principals.get((tenant_id, principal_id))

    async def get_scene_release(
        self, tenant_id: str, scene_id: str, scene_version: str
    ) -> SceneReleaseRecord | None:
        return self.releases.get((tenant_id, scene_id, scene_version))

    async def list_scene_releases(
        self,
        tenant_id: str,
        scene_id: str | None = None,
        *,
        status: str | None = None,
    ) -> tuple[SceneReleaseRecord, ...]:
        rows = [
            record
            for record in self.releases.values()
            if record.tenant_id == tenant_id
            and (scene_id is None or record.scene_id == scene_id)
            and (status is None or record.status == status)
        ]
        return tuple(
            sorted(
                rows,
                key=lambda item: (item.updated_at, item.created_at, item.scene_version),
                reverse=True,
            )
        )

    async def upsert_scene_release(self, record: SceneReleaseRecord) -> SceneReleaseRecord:
        self.releases[(record.tenant_id, record.scene_id, record.scene_version)] = record
        return record

    async def update_scene_release_status(
        self,
        tenant_id: str,
        scene_id: str,
        scene_version: str,
        status: str,
        *,
        updated_at: datetime,
    ) -> SceneReleaseRecord | None:
        existing = self.releases.get((tenant_id, scene_id, scene_version))
        if existing is None:
            return None
        updated = SceneReleaseRecord(
            existing.tenant_id,
            existing.scene_id,
            existing.scene_version,
            existing.manifest,
            status,  # type: ignore[arg-type]
            existing.created_at,
            updated_at,
        )
        self.releases[(tenant_id, scene_id, scene_version)] = updated
        return updated

    async def get_kb(self, tenant_id: str, kb_id: str) -> KBRecord | None:
        return self.kbs.get((tenant_id, kb_id))

    async def upsert_kb(self, record: KBRecord) -> KBRecord:
        existing = self.kbs.get((record.tenant_id, record.kb_id))
        if existing is not None and record.active_index_version is None:
            record = KBRecord(
                record.tenant_id,
                record.kb_id,
                record.name,
                existing.active_index_version,
                existing.created_at,
                record.updated_at,
            )
        self.kbs[(record.tenant_id, record.kb_id)] = record
        return record

    async def set_kb_active_index_version(
        self,
        tenant_id: str,
        kb_id: str,
        active_index_version: str | None,
        *,
        updated_at: datetime,
    ) -> KBRecord | None:
        existing = self.kbs.get((tenant_id, kb_id))
        if existing is None:
            return None
        updated = KBRecord(
            existing.tenant_id,
            existing.kb_id,
            existing.name,
            active_index_version,
            existing.created_at,
            updated_at,
        )
        self.kbs[(tenant_id, kb_id)] = updated
        return updated

    async def get_kb_index_version(
        self, tenant_id: str, kb_id: str, index_version: str
    ) -> KBIndexVersionRecord | None:
        return self.indexes.get((tenant_id, kb_id, index_version))

    async def list_kb_index_versions(
        self, tenant_id: str, kb_id: str, *, status: str | None = None
    ) -> tuple[KBIndexVersionRecord, ...]:
        rows = [
            record
            for record in self.indexes.values()
            if record.tenant_id == tenant_id
            and record.kb_id == kb_id
            and (status is None or record.status == status)
        ]
        return tuple(
            sorted(rows, key=lambda item: (item.created_at, item.index_version), reverse=True)
        )

    async def upsert_kb_index_version(self, record: KBIndexVersionRecord) -> KBIndexVersionRecord:
        self.indexes[(record.tenant_id, record.kb_id, record.index_version)] = record
        return record

    async def update_kb_index_version_status(
        self,
        tenant_id: str,
        kb_id: str,
        index_version: str,
        status: str,
        *,
        updated_at: datetime,
    ) -> KBIndexVersionRecord | None:
        existing = self.indexes.get((tenant_id, kb_id, index_version))
        if existing is None:
            return None
        updated = KBIndexVersionRecord(
            existing.tenant_id,
            existing.kb_id,
            existing.index_version,
            existing.embedding_model,
            existing.dim,
            status,  # type: ignore[arg-type]
            existing.created_at,
            updated_at,
        )
        self.indexes[(tenant_id, kb_id, index_version)] = updated
        return updated


class MemoryRuns:
    def __init__(self) -> None:
        self.refs: dict[tuple[str, str, str, str], int] = {}
        self.calls: list[tuple[str, str, str, str, tuple[str, ...]]] = []

    def set_refs(
        self, tenant_id: str, ref_kind: str, ref_key: str, ref_version: str, count: int
    ) -> None:
        self.refs[(tenant_id, ref_kind, ref_key, ref_version)] = count

    async def count_active_snapshot_refs(
        self,
        tenant_id: str,
        ref_kind: str,
        ref_key: str,
        ref_version: str,
        *,
        alias_ref_keys: Sequence[str] = (),
    ) -> int:
        self.calls.append((tenant_id, ref_kind, ref_key, ref_version, tuple(alias_ref_keys)))
        total = self.refs.get((tenant_id, ref_kind, ref_key, ref_version), 0)
        for alias in alias_ref_keys:
            total += self.refs.get((tenant_id, ref_kind, alias, ref_version), 0)
        return total


def _release_service() -> tuple[ReleaseService, MemoryControl, MemoryRuns, MemoryAudit]:
    audit = MemoryAudit()
    control, runs = MemoryControl(audit), MemoryRuns()
    return ReleaseService(control, runs, MemoryPolicy(), audit), control, runs, audit


def _kb_service(
    *, default_kb_id: str | None = "company-policy"
) -> tuple[KBService, MemoryControl, MemoryRuns, MemoryAudit]:
    audit = MemoryAudit()
    control, runs = MemoryControl(audit), MemoryRuns()
    return (
        KBService(control, runs, MemoryPolicy(), audit, default_kb_id=default_kb_id),
        control,
        runs,
        audit,
    )


async def test_release_unauthorized_and_disabled_principal_are_denied():
    service, control, _, audit = _release_service()
    with pytest.raises(AuthorizationError):
        await service.publish_release(
            _ctx(principal_id="employee", roles=frozenset({"employee"})),
            scene_id="knowledge_qa",
            scene_version="1",
            manifest={"a": 1},
        )
    assert control.releases == {}
    assert audit.events[-1]["result"] == "denied"
    assert audit.events[-1]["action"] == "release:publish"

    with pytest.raises(AuthorizationError):
        await service.activate_release(
            _ctx(principal_id="disabled"), scene_id="knowledge_qa", scene_version="1"
        )
    assert audit.events[-1]["result"] == "denied"


async def test_release_publish_activate_and_immutability():
    service, control, _, audit = _release_service()
    ctx = _ctx(roles=frozenset({"employee"}))
    published = await service.publish_release(
        ctx, scene_id="knowledge_qa", scene_version="1", manifest={"a": 1}
    )
    assert published.status == "active"
    assert audit.events[-1]["result"] == "ok"
    with pytest.raises(VersionConflict):
        await service.publish_release(
            ctx, scene_id="knowledge_qa", scene_version="1", manifest={"a": 2}
        )
    draft = await service.publish_release(
        ctx, scene_id="knowledge_qa", scene_version="2", manifest={"a": 1}, status="draft"
    )
    activated = await service.activate_release(ctx, scene_id="knowledge_qa", scene_version="2")
    assert draft.status == "draft" and activated.status == "active"
    retired = await service.retire_release(ctx, scene_id="knowledge_qa", scene_version="1")
    assert retired.status == "retired"
    with pytest.raises(VersionConflict):
        await service.publish_release(
            ctx, scene_id="knowledge_qa", scene_version="1", manifest={"a": 1}
        )
    assert control.releases[("tenant", "knowledge_qa", "1")].status == "retired"


async def test_release_publish_rejects_non_string_manifest_keys():
    service, control, _, audit = _release_service()
    ctx = _ctx()
    with pytest.raises(ValueError, match="JSON object keys must be strings"):
        await service.publish_release(
            ctx,
            scene_id="knowledge_qa",
            scene_version="keys",
            manifest={"nested": {"(1, 2)": "preserve", (1, 2): "overwrite"}},
        )
    assert control.releases == {}
    assert audit.events == []


async def test_release_retire_active_refs_force_and_idempotent():
    service, _, runs, audit = _release_service()
    ctx = _ctx()
    await service.publish_release(
        ctx, scene_id="knowledge_qa", scene_version="1", manifest={"a": 1}
    )
    runs.set_refs("tenant", "scene", "knowledge_qa", "1", 2)
    with pytest.raises(ActiveReferencesError):
        await service.retire_release(ctx, scene_id="knowledge_qa", scene_version="1")
    assert audit.events[-1]["payload_jsonb"]["reason"] == "active_references_exist"
    retiring = await service.retire_release(
        ctx, scene_id="knowledge_qa", scene_version="1", force=True
    )
    assert retiring.status == "retiring"
    with pytest.raises(VersionConflict):
        await service.publish_release(
            ctx,
            scene_id="knowledge_qa",
            scene_version="1",
            manifest={"a": 1},
            status="draft",
        )
    runs.set_refs("tenant", "scene", "knowledge_qa", "1", 0)
    retired = await service.retire_release(ctx, scene_id="knowledge_qa", scene_version="1")
    assert retired.status == "retired"
    again = await service.retire_release(ctx, scene_id="knowledge_qa", scene_version="1")
    assert again.status == "retired"


async def test_kb_unauthorized_denied_and_switch_rules():
    service, control, _, audit = _kb_service()
    with pytest.raises(AuthorizationError):
        await service.register_kb(
            _ctx(principal_id="employee", roles=frozenset({"employee"})),
            kb_id="company-policy",
            name="Policy",
        )
    assert control.kbs == {}
    assert audit.events[-1]["result"] == "denied"

    ctx = _ctx()
    await service.register_kb(ctx, kb_id="company-policy", name="Policy")
    building = await service.register_index_version(
        ctx,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
    )
    assert building.status == "building"
    with pytest.raises(VersionConflict):
        await service.switch_active_index(ctx, kb_id="company-policy", index_version="v1")
    await service.activate_index_version(ctx, kb_id="company-policy", index_version="v1")
    switched = await service.switch_active_index(ctx, kb_id="company-policy", index_version="v1")
    assert switched.active_index_version == "v1"
    await service.register_index_version(
        ctx,
        kb_id="company-policy",
        index_version="v2",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await service.switch_active_index(ctx, kb_id="company-policy", index_version="v2")
    old = await control.get_kb_index_version("tenant", "company-policy", "v1")
    assert old is not None and old.status == "active"
    again = await service.register_kb(ctx, kb_id="company-policy", name="Policy v2")
    assert again.active_index_version == "v2"


async def test_kb_retire_default_alias_force_and_active_pointer():
    service, _, runs, audit = _kb_service()
    ctx = _ctx()
    await service.register_kb(ctx, kb_id="company-policy", name="Policy")
    await service.register_index_version(
        ctx,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await service.switch_active_index(ctx, kb_id="company-policy", index_version="v1")
    await service.register_index_version(
        ctx,
        kb_id="company-policy",
        index_version="v2",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    with pytest.raises(VersionConflict):
        await service.retire_index_version(ctx, kb_id="company-policy", index_version="v1")
    assert audit.events[-1]["payload_jsonb"]["reason"] == "active_index_pointer"

    await service.switch_active_index(ctx, kb_id="company-policy", index_version="v2")
    runs.set_refs("tenant", "index", "default", "v1", 1)
    with pytest.raises(ActiveReferencesError):
        await service.retire_index_version(ctx, kb_id="company-policy", index_version="v1")
    assert runs.calls[-1][-1] == ("default",)
    retiring = await service.retire_index_version(
        ctx, kb_id="company-policy", index_version="v1", force=True
    )
    assert retiring.status == "retiring"
    runs.set_refs("tenant", "index", "default", "v1", 0)
    retired = await service.retire_index_version(ctx, kb_id="company-policy", index_version="v1")
    assert retired.status == "retired"

    other, _, other_runs, _ = _kb_service(default_kb_id="company-policy")
    await other.register_kb(ctx, kb_id="other", name="Other")
    await other.register_index_version(
        ctx, kb_id="other", index_version="v1", embedding_model="bge-m3", dim=1024, status="active"
    )
    other_runs.set_refs("tenant", "index", "other", "v1", 0)
    await other.retire_index_version(ctx, kb_id="other", index_version="v1")
    assert other_runs.calls[-1][-1] == ()


async def test_release_cannot_demote_active_or_rewrite_manifest():
    service, control, _, audit = _release_service()
    ctx = _ctx()
    await service.publish_release(
        ctx, scene_id="knowledge_qa", scene_version="1", manifest={"n": 1e20}
    )
    stored = control.releases[("tenant", "knowledge_qa", "1")]
    assert stored.manifest["n"] == 100000000000000000000
    republished = await service.publish_release(
        ctx, scene_id="knowledge_qa", scene_version="1", manifest={"n": 1e20}
    )
    assert republished.status == "active"
    with pytest.raises(VersionConflict):
        await service.publish_release(
            ctx,
            scene_id="knowledge_qa",
            scene_version="1",
            manifest={"n": 1e20},
            status="draft",
        )
    assert audit.events[-1]["result"] == "denied"
    with pytest.raises(VersionConflict):
        await service.publish_release(
            ctx, scene_id="knowledge_qa", scene_version="1", manifest={"n": 2}
        )
    assert control.releases[("tenant", "knowledge_qa", "1")].status == "active"
    assert control.releases[("tenant", "knowledge_qa", "1")].manifest["n"] == 100000000000000000000


async def test_kb_pointer_and_index_status_constraints():
    service, control, runs, audit = _kb_service()
    ctx = _ctx()
    await service.register_kb(ctx, kb_id="company-policy", name="Policy")
    await service.register_index_version(
        ctx,
        kb_id="company-policy",
        index_version="v1",
        embedding_model="bge-m3",
        dim=1024,
    )
    with pytest.raises(VersionConflict):
        await service.register_kb(
            ctx, kb_id="company-policy", name="Policy", active_index_version="v1"
        )
    await service.activate_index_version(ctx, kb_id="company-policy", index_version="v1")
    await service.switch_active_index(ctx, kb_id="company-policy", index_version="v1")
    with pytest.raises(VersionConflict):
        await service.register_index_version(
            ctx,
            kb_id="company-policy",
            index_version="v1",
            embedding_model="other-model",
            dim=8,
            status="building",
        )
    current = await control.get_kb_index_version("tenant", "company-policy", "v1")
    assert current is not None
    assert current.status == "active"
    assert current.embedding_model == "bge-m3"
    assert current.dim == 1024
    await service.register_index_version(
        ctx,
        kb_id="company-policy",
        index_version="v2",
        embedding_model="bge-m3",
        dim=1024,
        status="active",
    )
    await service.switch_active_index(ctx, kb_id="company-policy", index_version="v2")
    runs.set_refs("tenant", "index", "company-policy", "v1", 1)
    retiring = await service.retire_index_version(
        ctx, kb_id="company-policy", index_version="v1", force=True
    )
    assert retiring.status == "retiring"
    with pytest.raises(VersionConflict):
        await service.register_index_version(
            ctx,
            kb_id="company-policy",
            index_version="v1",
            embedding_model="bge-m3",
            dim=1024,
            status="active",
        )
    with pytest.raises(VersionConflict):
        await service.register_kb(
            ctx, kb_id="company-policy", name="Policy", active_index_version="v1"
        )
    assert audit.events[-1]["result"] == "denied"
