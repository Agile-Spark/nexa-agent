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
