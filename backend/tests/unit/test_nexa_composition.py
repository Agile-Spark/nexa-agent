import json

import httpx
import pytest

from nexa.composition.wiring import build_container
from nexa.contracts.errors import ModelRequestError, ReplayBlocked
from nexa.contracts.ports.connector_write import WriteLookupStatus


def test_all_roles_and_scenario_view():
    for role in ("api", "worker", "cli", "offline_replay"):
        container = build_container(role)
        assert container.role == role
        assert not hasattr(container.for_scenario(), "biz_write")


def test_offline_replay_blocks_writes():
    async def run():
        container = build_container("offline_replay")
        with pytest.raises(ReplayBlocked):
            await container.biz_write.send(None, "op", "resource", {})
        with pytest.raises(ReplayBlocked):
            await container.biz_write.lookup(None, "op")

    import asyncio

    asyncio.run(run())


def test_offline_replay_container_disables_writes_and_ledger(tmp_path):
    from nexa.composition.container import NoOpAuditLogPort, ReplayBlockedWritePort
    from nexa.composition.settings import NexaSettings
    from nexa.l5_model_gateway import ModelGateway

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )
    container = build_container("offline_replay", settings)
    assert isinstance(container.biz_write, ReplayBlockedWritePort)
    assert isinstance(container.model_gateway, ModelGateway)
    assert container.model_gateway._ledger._hook is None
    assert isinstance(container.audit_log, NoOpAuditLogPort)
    assert container.run_pool is not None
    assert "default_transaction_read_only=on" in container.run_pool.kwargs["options"]
    assert container.control_store is not None
    assert container.control_store._read_only is True
    assert container.release_service is None
    assert container.kb_service is None
    assert container.job_queue is None
    assert container.lease_sweeper is None
    assert container.worker_runtime is None
    assert container.run_service is not None
    assert container.run_service.offline_replay is True
    live = build_container(
        "api",
        NexaSettings(
            database_url="postgresql://nexa-offline-replay.invalid/db",
            model_config_path=str(path),
            embedding_provider="litellm",
        ),
    )
    assert live.model_gateway is not None
    assert live.model_gateway._ledger._hook is not None
    assert live.run_service is not None
    assert live.run_service.offline_replay is False
    with pytest.raises(ReplayBlocked, match="live write"):
        build_container(
            "offline_replay",
            settings,
            scenario_registry=live.run_service.scenario_registry,
        )


def test_offline_replay_rejects_wrapped_live_scenarios_and_keeps_custom_offline(tmp_path):
    import functools

    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import wire_offline_replay
    from nexa.l3_scenarios.controlled import ControlledScenario

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )
    live = build_container("worker", settings)
    assert live.run_service is not None
    inner = live.run_service.scenario_registry["general_chat"]["1"]

    class SlotsWrap:
        __slots__ = ("inner", "manifest")
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            self.inner = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.inner.advance(ctx, checkpoint_id, signal)

    class StringSlotWrap:
        __slots__ = "inner"
        scene_id = "general_chat"
        scene_version = "1"
        manifest = inner.manifest

        def __init__(self, wrapped):
            self.inner = wrapped

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.inner.advance(ctx, checkpoint_id, signal)

    class UnassignedSlotWrap:
        __slots__ = ("inner", "manifest", "unused")
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            self.inner = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.inner.advance(ctx, checkpoint_id, signal)

    def closure_wrap(wrapped):
        class ClosureWrap:
            scene_id = wrapped.scene_id
            scene_version = wrapped.scene_version
            manifest = wrapped.manifest

            async def advance(self, ctx, checkpoint_id, signal):
                return await wrapped.advance(ctx, checkpoint_id, signal)

        return ClosureWrap()

    class PartialWrap:
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            self.advance_fn = functools.partial(wrapped.advance)
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.advance_fn(ctx, checkpoint_id, signal)

    for wrapped in (
        SlotsWrap(inner),
        StringSlotWrap(inner),
        UnassignedSlotWrap(inner),
        closure_wrap(inner),
        PartialWrap(inner),
    ):
        registry = {"general_chat": {"1": wrapped}}
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(settings, scenario_registry=registry)
        with pytest.raises(ReplayBlocked, match="live write"):
            build_container("offline_replay", settings, scenario_registry=registry)

    class OfflineSlots:
        __slots__ = ("manifest", "note")
        scene_id = "runtime_check"
        scene_version = "1"

        def __init__(self):
            self.manifest = ControlledScenario.manifest
            self.note = "offline-custom"

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    custom = wire_offline_replay(
        settings, scenario_registry={"runtime_check": {"1": OfflineSlots()}}
    )
    assert custom.run_service is not None
    assert custom.run_service.offline_replay is True


async def test_offline_replay_rejects_private_and_dict_slot_live_wrappers(tmp_path):
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import run_offline_replay, wire_offline_replay
    from nexa.l3_scenarios.controlled import ControlledScenario

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )
    live = build_container("worker", settings)
    assert live.run_service is not None
    inner = live.run_service.scenario_registry["general_chat"]["1"]

    class PrivateSlotWrap:
        __slots__ = ("__inner", "manifest")
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            self.__inner = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.__inner.advance(ctx, checkpoint_id, signal)

    class DictSlotWrap:
        __slots__ = {"inner": "wrapped", "manifest": "doc"}
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            self.inner = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.inner.advance(ctx, checkpoint_id, signal)

    for wrapped in (PrivateSlotWrap(inner), DictSlotWrap(inner)):
        registry = {"general_chat": {"1": wrapped}}
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(settings, scenario_registry=registry)
        with pytest.raises(ReplayBlocked, match="live write"):
            await run_offline_replay(
                settings,
                tenant_id="default",
                run_id="queued",
                scenario_registry=registry,
            )

    class OfflinePrivateSlots:
        __slots__ = ("__manifest", "__note")
        scene_id = "runtime_check"
        scene_version = "1"

        def __init__(self):
            self.__manifest = ControlledScenario.manifest
            self.__note = "offline-private"

        @property
        def manifest(self):
            return self.__manifest

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    class OfflineDictSlots:
        __slots__ = {"manifest": "doc", "note": "offline"}
        scene_id = "runtime_check"
        scene_version = "1"

        def __init__(self):
            self.manifest = ControlledScenario.manifest
            self.note = "offline-dict"

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    for scenario in (OfflinePrivateSlots(), OfflineDictSlots()):
        custom = wire_offline_replay(settings, scenario_registry={"runtime_check": {"1": scenario}})
        assert custom.run_service is not None
        assert custom.run_service.offline_replay is True


async def test_offline_replay_rejects_container_subclass_slot_live_wrappers(tmp_path):
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import run_offline_replay, wire_offline_replay

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )
    live = build_container("worker", settings)
    assert live.run_service is not None
    inner = live.run_service.scenario_registry["general_chat"]["1"]

    class DictSlotWrap(dict):
        __slots__ = {"inner": "wrapped", "manifest": "doc"}
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            super().__init__()
            self.inner = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.inner.advance(ctx, checkpoint_id, signal)

    class ListPrivateSlotWrap(list):
        __slots__ = ("__inner", "manifest")
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            super().__init__()
            self.__inner = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.__inner.advance(ctx, checkpoint_id, signal)

    for wrapped in (DictSlotWrap(inner), ListPrivateSlotWrap(inner)):
        registry = {"general_chat": {"1": wrapped}}
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(settings, scenario_registry=registry)
        with pytest.raises(ReplayBlocked, match="live write"):
            await run_offline_replay(
                settings,
                tenant_id="default",
                run_id="queued",
                scenario_registry=registry,
            )


async def test_offline_replay_accepts_foreign_member_descriptor_custom_scenario(tmp_path):
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import run_offline_replay, wire_offline_replay
    from nexa.l3_scenarios.controlled import ControlledScenario

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )

    class SlotOwner:
        __slots__ = ("hidden",)

    class OfflineForeignDescriptor:
        __slots__ = ("manifest", "note")
        scene_id = "runtime_check"
        scene_version = "1"
        foreign_member = SlotOwner.hidden

        def __init__(self):
            self.manifest = ControlledScenario.manifest
            self.note = "offline-foreign-descriptor"

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    scenario = OfflineForeignDescriptor()
    registry = {"runtime_check": {"1": scenario}}
    custom = wire_offline_replay(settings, scenario_registry=registry)
    assert custom.run_service is not None
    assert custom.run_service.offline_replay is True
    if custom.run_pool is not None:
        await custom.run_pool.close()
    with pytest.raises(Exception, match="run store unavailable"):
        await run_offline_replay(
            settings,
            tenant_id="default",
            run_id="queued",
            scenario_registry=registry,
        )


async def test_offline_replay_rejects_class_attribute_live_wrappers(tmp_path):
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import run_offline_replay, wire_offline_replay

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )
    live = build_container("worker", settings)
    assert live.run_service is not None
    inner = live.run_service.scenario_registry["general_chat"]["1"]

    class InstanceAttrWrap:
        scene_id = "general_chat"
        scene_version = "1"

        def __init__(self, wrapped):
            self.live = wrapped
            self.manifest = wrapped.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.live.advance(ctx, checkpoint_id, signal)

    class ClassAttrWrap:
        scene_id = "general_chat"
        scene_version = "1"
        live = inner
        manifest = inner.manifest

        async def advance(self, ctx, checkpoint_id, signal):
            return await self.live.advance(ctx, checkpoint_id, signal)

    for wrapped in (InstanceAttrWrap(inner), ClassAttrWrap()):
        registry = {"general_chat": {"1": wrapped}}
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(settings, scenario_registry=registry)
        with pytest.raises(ReplayBlocked, match="live write"):
            await run_offline_replay(
                settings,
                tenant_id="default",
                run_id="queued",
                scenario_registry=registry,
            )


async def test_offline_replay_accepts_class_level_metadata_custom_scenario(tmp_path):
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import run_offline_replay, wire_offline_replay
    from nexa.l3_scenarios.controlled import ControlledScenario

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    settings = NexaSettings(
        database_url="postgresql://nexa-offline-replay.invalid/db",
        model_config_path=str(path),
        embedding_provider="litellm",
    )

    class SlotOwner:
        __slots__ = ("hidden",)

    class OfflineClassMetadata:
        __slots__ = ("manifest",)
        scene_id = "runtime_check"
        scene_version = "1"
        note = "offline-class-metadata"
        retries = 3
        enabled = True
        ratio = 1.5
        empty = None
        owner = SlotOwner
        foreign_member = SlotOwner.hidden

        def __init__(self):
            self.manifest = ControlledScenario.manifest

        @staticmethod
        def label():
            return "offline-class-metadata"

        @classmethod
        def kind(cls):
            return cls.scene_id

        @property
        def title(self):
            return self.note

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    scenario = OfflineClassMetadata()
    registry = {"runtime_check": {"1": scenario}}
    custom = wire_offline_replay(settings, scenario_registry=registry)
    assert custom.run_service is not None
    assert custom.run_service.offline_replay is True
    if custom.run_pool is not None:
        await custom.run_pool.close()
    with pytest.raises(Exception, match="run store unavailable"):
        await run_offline_replay(
            settings,
            tenant_id="default",
            run_id="queued",
            scenario_registry=registry,
        )


async def test_offline_replay_rejects_worker_runtime_check_writable_checkpoint(tmp_path):
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import run_offline_replay, wire_offline_replay

    settings = NexaSettings(database_url="postgresql://nexa-offline-replay.invalid/db")
    worker = build_container("worker", settings)
    assert worker.run_service is not None
    runtime_check = worker.run_service.scenario_registry["runtime_check"]["1"]
    registry = {"runtime_check": {"1": runtime_check}}
    with pytest.raises(ReplayBlocked, match="live write"):
        wire_offline_replay(settings, scenario_registry=registry)
    with pytest.raises(ReplayBlocked, match="live write"):
        await run_offline_replay(
            settings,
            tenant_id="default",
            run_id="queued",
            scenario_registry=registry,
        )
    default = wire_offline_replay(settings)
    assert default.run_service is not None
    assert default.run_pool is not None
    assert "default_transaction_read_only=on" in default.run_pool.kwargs["options"]
    await default.run_pool.close()


def test_api_placeholder_write_lookup_uses_shared_status_enum():
    async def run():
        result = await build_container("api").biz_write.lookup(None, "op")
        assert isinstance(result.status, WriteLookupStatus)
        assert result.status.value == "indeterminate"

    import asyncio

    asyncio.run(run())


def test_composition_mounts_model_gateway_and_handles_missing_config(tmp_path, monkeypatch):
    from nexa.composition.settings import NexaSettings
    from nexa.l5_model_gateway import ModelGateway

    monkeypatch.setenv("RAG_MODEL_CONFIG", "")
    monkeypatch.setenv("RAG_EMBEDDING_PROVIDER", "litellm")
    assert build_container("api", NexaSettings.from_env()).model_gateway is None
    assert build_container("api", NexaSettings(model_config_path="")).model_gateway is None
    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    monkeypatch.setenv("RAG_MODEL_CONFIG", str(path))
    container = build_container("api", NexaSettings.from_env())
    assert isinstance(container.model_gateway, ModelGateway)
    assert container.for_scenario().model_gateway is container.model_gateway


async def test_composition_routes_local_embedding_with_explicit_settings(tmp_path, monkeypatch):
    from nexa.composition.settings import NexaSettings
    from nexa.contracts.model import EmbedRequest, EmbedResponse
    from nexa.l6_adapters.model_runtime import LocalBgeM3Embedder

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    monkeypatch.setenv("RAG_MODEL_CONFIG", str(path))
    monkeypatch.setenv("RAG_EMBEDDING_PROVIDER", "local")
    monkeypatch.setenv("RAG_EMBEDDING_MODEL_DIR", str(tmp_path))
    monkeypatch.setenv("RAG_EMBED_DEVICE", "cpu")
    monkeypatch.setenv("RAG_EMBED_BATCH_SIZE", "3")

    async def embed(self, request):
        assert self.config.model_dir == tmp_path
        assert self.config.device == "cpu"
        assert self.config.batch_size == 3
        assert request == EmbedRequest("bge-m3", ("example",), timeout=60.0)
        return EmbedResponse(((1.0,),), "bge-m3", "local")

    monkeypatch.setattr(LocalBgeM3Embedder, "aembed", embed)
    gateway = build_container("api", NexaSettings.from_env()).model_gateway
    assert (await gateway.aembed(EmbedRequest("bge-m3", ("example",)))).provider == "local"


@pytest.mark.parametrize("override", [False, True])
def test_model_settings_file_is_read_with_process_environment_priority(
    tmp_path, monkeypatch, override
):
    from nexa.composition import settings

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: chat\n    litellm_params: {model: openai/gpt-4o-mini}\n"
    )
    values = {
        "RAG_MODEL_CONFIG": str(path),
        "RAG_CHAT_MODEL": "file-chat",
        "RAG_EMBEDDING_PROVIDER": "local",
        "RAG_EMBEDDING_MODEL": "bge-m3",
        "RAG_MODEL_CACHE": str(tmp_path / "cache"),
        "RAG_EMBED_DEVICE": "cpu",
        "RAG_EMBEDDING_DIM": "1024",
        "RAG_EMBED_BATCH_SIZE": "6",
    }
    env_file = tmp_path / ("custom.env" if override else ".env")
    env_file.write_text("".join(f"{key}={value}\n" for key, value in values.items()))
    for key in (*values, "RAG_EMBEDDING_MODEL_DIR", "RAG_MODEL_DIR", "RAG_ENV_FILE"):
        monkeypatch.delenv(key, raising=False)
    if override:
        monkeypatch.setenv("RAG_ENV_FILE", str(env_file))
    else:
        monkeypatch.setattr(
            settings, "__file__", str(tmp_path / "src/nexa/composition/settings.py")
        )
    monkeypatch.setenv("RAG_EMBED_BATCH_SIZE", "3")
    parsed = settings.NexaSettings.from_env()
    assert parsed.model_config_path == str(path)
    assert parsed.chat_model == "file-chat"
    assert parsed.local_embedding_model_dir == str(tmp_path / "cache/BAAI/bge-m3")
    assert parsed.embedding_provider == "local" and parsed.embedding_model == "bge-m3"
    assert parsed.local_embedding_device == "cpu" and parsed.local_embedding_dim == 1024
    assert parsed.local_embedding_batch_size == 3
    assert build_container("api", parsed).model_gateway is not None
    monkeypatch.setenv("RAG_CHAT_MODEL", "environment-chat")
    assert settings.NexaSettings.from_env().chat_model == "environment-chat"
    monkeypatch.setenv("RAG_MODEL_CONFIG", "")
    assert build_container("api").model_gateway is None


def test_model_cache_strips_legacy_whitespace_before_expanding_home(tmp_path, monkeypatch):
    from nexa.composition.settings import NexaSettings

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("RAG_MODEL_CACHE", "  ~/cache  ")
    assert NexaSettings.from_env().local_embedding_model_dir == str(tmp_path / "cache/BAAI/bge-m3")


def test_composition_refuses_remote_deployment_of_selected_local_model(tmp_path):
    from nexa.composition.settings import NexaSettings

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n  - model_name: bge-m3\n    model_info: {mode: embedding}\n"
        "    litellm_params: {model: openai/bge-m3}\n"
    )
    with pytest.raises(ModelRequestError, match="Local embedding model 'bge-m3'"):
        build_container(
            "api",
            NexaSettings(model_config_path=str(path), local_embedding_model_dir=str(tmp_path)),
        )
    assert (
        build_container(
            "api", NexaSettings(model_config_path=str(path), embedding_provider="litellm")
        ).model_gateway
        is not None
    )


@pytest.mark.parametrize("embedding_provider", ["local", "litellm"])
async def test_embedding_fallback_respects_selected_local_boundary(
    tmp_path, monkeypatch, embedding_provider
):
    from nexa.composition.settings import NexaSettings
    from nexa.contracts.errors import ModelUnavailableError
    from nexa.contracts.model import EmbedRequest
    from nexa.l6_adapters.model_runtime import LocalBgeM3Embedder

    path = tmp_path / "models.yaml"
    path.write_text(
        "model_list:\n"
        "  - model_name: bge-m3\n"
        "    model_info: {mode: embedding, provider: local}\n"
        "    litellm_params: {model: local/bge-m3}\n"
        "  - model_name: remote-bge\n"
        "    model_info: {mode: embedding}\n"
        "    litellm_params:\n"
        "      model: openai/text-embedding-3-small\n"
        "      api_key: mock-key\n"
        "      api_base: https://mock.invalid/v1\n"
        "router_settings:\n"
        "  fallbacks: [{bge-m3: [remote-bge]}]\n"
    )
    local_inputs = []
    wire_inputs = []

    async def unavailable(_embedder, request):
        local_inputs.append(request.texts)
        raise ModelUnavailableError("local weights unavailable")

    async def send(_client, request, **kwargs):
        assert request.url.host == "mock.invalid"
        wire_inputs.append(json.loads(request.content)["input"])
        return httpx.Response(
            200, request=request, json={"data": [{"index": 0, "embedding": [1.0] * 1024}]}
        )

    monkeypatch.setattr(LocalBgeM3Embedder, "aembed", unavailable)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    client = build_container(
        "api", NexaSettings(model_config_path=str(path), embedding_provider=embedding_provider)
    ).model_gateway
    request = EmbedRequest("bge-m3", ("private",))
    if embedding_provider == "local":
        with pytest.raises(ModelUnavailableError, match="local weights"):
            await client.aembed(request)
        assert not wire_inputs
        assert (await client.aembed(EmbedRequest("remote-bge", ("public",)))).provider == "openai"
        assert wire_inputs == [["public"]]
    else:
        assert (await client.aembed(request)).provider == "openai"
        assert wire_inputs == [["private"]]
    assert local_inputs == [("private",)]


def test_composition_assembles_write_ledger_tools_and_business_ops():
    from nexa.composition.settings import NexaSettings
    from nexa.l6_adapters.connectors import FaultInjectableTicketConnector
    from nexa.l6_adapters.repositories.operation_ledger_repo import (
        PostgresOperationLedgerRepository,
    )

    settings = NexaSettings(database_url="postgresql://nexa-offline-replay.invalid/db")
    live = build_container("worker", settings)
    assert isinstance(live.operation_ledger, PostgresOperationLedgerRepository)
    assert live.operation_ledger._read_only is False
    assert live.tool_registry is not None
    assert any(spec.name == "biz_create_ticket" for spec in live.tool_registry.list_specs("write"))
    assert live.run_service is not None
    assert "business_ops" in live.run_service.scenario_registry
    replay = build_container("offline_replay", settings)
    assert isinstance(replay.operation_ledger, PostgresOperationLedgerRepository)
    assert replay.operation_ledger._read_only is True
    with pytest.raises(ReplayBlocked, match="live write"):
        build_container(
            "offline_replay",
            settings,
            biz_write=FaultInjectableTicketConnector(),
        )
    writable = PostgresOperationLedgerRepository(
        "postgresql://nexa-offline-replay.invalid/db", read_only=False
    )

    class _Bound:
        scene_id = "bound"
        scene_version = "1"
        manifest = live.run_service.scenario_registry["business_ops"]["1"].manifest

        def __init__(self):
            self.ledger = writable

        async def advance(self, ctx, checkpoint_id, signal):
            raise AssertionError("offline replay must reject live bindings first")

    with pytest.raises(ReplayBlocked, match="live write"):
        build_container(
            "offline_replay",
            settings,
            scenario_registry={"bound": {"1": _Bound()}},
        )
    assert isinstance(live.biz_write, FaultInjectableTicketConnector)


def test_offline_replay_rejects_custom_write_adapters_and_default_arguments():
    import functools

    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import wire_offline_replay
    from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
    from nexa.l3_scenarios.controlled import ControlledScenario
    from nexa.l6_adapters.connectors import FaultInjectableTicketConnector
    from nexa.l6_adapters.repositories.operation_ledger_repo import (
        PostgresOperationLedgerRepository,
    )

    settings = NexaSettings(database_url="postgresql://nexa-offline-replay.invalid/db")

    class CustomWriteAdapter:
        is_production = False

        async def send(self, ctx, operation_id, target_resource, payload):
            return {"ticket_id": "custom"}

        async def lookup(self, ctx, operation_id):
            return WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)

    with pytest.raises(ReplayBlocked, match="live write"):
        build_container(
            "offline_replay",
            settings,
            biz_write=CustomWriteAdapter(),
        )
    with pytest.raises(ReplayBlocked, match="live write"):
        wire_offline_replay(settings, biz_write=CustomWriteAdapter())

    class FieldWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, write):
            self.write = write

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    with pytest.raises(ReplayBlocked, match="live write"):
        wire_offline_replay(
            settings,
            scenario_registry={"runtime_check": {"1": FieldWrap(CustomWriteAdapter())}},
        )

    connector = FaultInjectableTicketConnector()
    writable = PostgresOperationLedgerRepository(
        "postgresql://nexa-offline-replay.invalid/db", read_only=False
    )

    class DefaultsWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        async def advance(self, ctx, checkpoint_id, signal, connector=connector):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

        def bound_ledger(self, *, ledger=writable):
            return ledger

    class KwDefaultsWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        async def advance(self, ctx, checkpoint_id, signal, *, connector=connector):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    def _advance_with_default(ctx, checkpoint_id, signal, connector=connector):
        from nexa.contracts.run import ScenarioOutcome

        return ScenarioOutcome("succeeded")

    class PartialWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self):
            self.advance = functools.partial(_advance_with_default, connector=connector)

    class BoundMethodWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, wrapped):
            self.advance = wrapped.advance

    for wrapped in (
        DefaultsWrap(),
        KwDefaultsWrap(),
        PartialWrap(),
        BoundMethodWrap(DefaultsWrap()),
    ):
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(
                settings,
                scenario_registry={"runtime_check": {"1": wrapped}},
            )
        with pytest.raises(ReplayBlocked, match="live write"):
            build_container(
                "offline_replay",
                settings,
                scenario_registry={"runtime_check": {"1": wrapped}},
            )


def test_offline_replay_rejects_deque_wrapped_defaults_and_blocked_port_subclass():
    import functools
    from collections import deque

    from nexa.composition.container import ReplayBlockedWritePort
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import wire_offline_replay
    from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
    from nexa.l3_scenarios.controlled import ControlledScenario
    from nexa.l6_adapters.repositories.operation_ledger_repo import (
        PostgresOperationLedgerRepository,
    )

    settings = NexaSettings(database_url="postgresql://nexa-offline-replay.invalid/db")

    class CustomWriteAdapter:
        is_production = False

        async def send(self, ctx, operation_id, target_resource, payload):
            return {"ticket_id": "custom"}

        async def lookup(self, ctx, operation_id):
            return WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)

    class DequeFieldWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, write):
            self.write = deque([write])

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    writable = PostgresOperationLedgerRepository(
        "postgresql://nexa-offline-replay.invalid/db", read_only=False
    )

    def original_bound(self, *, ledger=writable):
        return ledger

    def wrapped_bound(self, *args, **kwargs):
        return original_bound(self, *args, **kwargs)

    functools.update_wrapper(wrapped_bound, original_bound)

    class WrappedMethodWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest
        bound = wrapped_bound

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    class OverrideReplay(ReplayBlockedWritePort):
        async def send(self, *args, **kwargs):
            return {"ticket_id": "subclass"}

        async def lookup(self, *args, **kwargs):
            return WriteLookupResult(WriteLookupStatus.SUCCEEDED)

    class SubclassPortWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self):
            self.write = OverrideReplay()

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    for wrapped in (
        DequeFieldWrap(CustomWriteAdapter()),
        WrappedMethodWrap(),
        SubclassPortWrap(),
    ):
        with pytest.raises(ReplayBlocked, match="live write"):
            wire_offline_replay(
                settings,
                scenario_registry={"runtime_check": {"1": wrapped}},
            )
        with pytest.raises(ReplayBlocked, match="live write"):
            build_container(
                "offline_replay",
                settings,
                scenario_registry={"runtime_check": {"1": wrapped}},
            )
    with pytest.raises(ReplayBlocked, match="live write"):
        wire_offline_replay(settings, biz_write=OverrideReplay())


def test_offline_replay_rejects_builtin_bound_method_holding_live_write():
    from collections import deque

    from nexa.composition.container import ReplayBlockedWritePort
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import wire_offline_replay
    from nexa.contracts.ports.connector_write import WriteLookupResult, WriteLookupStatus
    from nexa.l3_scenarios.controlled import ControlledScenario

    settings = NexaSettings(database_url="postgresql://nexa-offline-replay.invalid/db")

    class CustomWriteAdapter:
        is_production = False

        async def send(self, ctx, operation_id, target_resource, payload):
            return {"ticket_id": "custom"}

        async def lookup(self, ctx, operation_id):
            return WriteLookupResult(WriteLookupStatus.DEFINITELY_NOT_ACCEPTED)

    class BoundBuiltinWrap:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, write):
            queue = deque([write])
            self.take = queue.popleft

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    with pytest.raises(ReplayBlocked, match="live write"):
        wire_offline_replay(
            settings,
            scenario_registry={"runtime_check": {"1": BoundBuiltinWrap(CustomWriteAdapter())}},
        )
    with pytest.raises(ReplayBlocked, match="live write"):
        build_container(
            "offline_replay",
            settings,
            scenario_registry={"runtime_check": {"1": BoundBuiltinWrap(CustomWriteAdapter())}},
        )
    wire_offline_replay(
        settings,
        scenario_registry={"runtime_check": {"1": BoundBuiltinWrap(ReplayBlockedWritePort())}},
    )
    build_container(
        "offline_replay",
        settings,
        scenario_registry={"runtime_check": {"1": BoundBuiltinWrap(ReplayBlockedWritePort())}},
    )


def test_offline_replay_rejects_custom_writable_ledger_adapter():
    from nexa.composition.settings import NexaSettings
    from nexa.composition.wiring import wire_offline_replay
    from nexa.l3_scenarios.controlled import ControlledScenario
    from nexa.l6_adapters.repositories.operation_ledger_repo import (
        PostgresOperationLedgerRepository,
    )

    settings = NexaSettings(database_url="postgresql://nexa-offline-replay.invalid/db")

    class CustomLedgerAdapter:
        def __init__(self, database_url: str) -> None:
            self._database_url = database_url

        def _repo(self):
            return PostgresOperationLedgerRepository(self._database_url, read_only=False)

        async def get_operation(self, tenant_id, operation_id):
            return await self._repo().get_operation(tenant_id, operation_id)

        async def reserve_once(self, req):
            return await self._repo().reserve_once(req)

        async def update_status(self, **kwargs):
            return await self._repo().update_status(**kwargs)

    class ReadOnlyLedgerAdapter(CustomLedgerAdapter):
        read_only = True

        def _repo(self):
            return PostgresOperationLedgerRepository(self._database_url, read_only=True)

    class BoundLedger:
        scene_id = "runtime_check"
        scene_version = "1"
        manifest = ControlledScenario.manifest

        def __init__(self, ledger):
            self.ledger = ledger

        async def advance(self, ctx, checkpoint_id, signal):
            from nexa.contracts.run import ScenarioOutcome

            return ScenarioOutcome("succeeded")

    with pytest.raises(ReplayBlocked, match="live write"):
        wire_offline_replay(
            settings,
            scenario_registry={
                "runtime_check": {"1": BoundLedger(CustomLedgerAdapter(settings.database_url))}
            },
        )
    wire_offline_replay(
        settings,
        scenario_registry={
            "runtime_check": {"1": BoundLedger(ReadOnlyLedgerAdapter(settings.database_url))}
        },
    )
