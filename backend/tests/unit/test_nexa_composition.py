import pytest

from nexa.composition.wiring import build_container
from nexa.contracts.errors import ReplayBlocked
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


def test_api_placeholder_write_lookup_uses_shared_status_enum():
    async def run():
        result = await build_container("api").biz_write.lookup(None, "op")
        assert isinstance(result.status, WriteLookupStatus)
        assert result.status.value == "definitely_not_accepted"

    import asyncio

    asyncio.run(run())


def test_composition_mounts_model_gateway_and_handles_missing_config(tmp_path, monkeypatch):
    from nexa.composition.settings import NexaSettings
    from nexa.l5_model_gateway import ModelGateway

    monkeypatch.delenv("RAG_MODEL_CONFIG", raising=False)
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
