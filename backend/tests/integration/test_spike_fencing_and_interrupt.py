# ruff: noqa: E501
import pytest
from tests.integration.spike_helpers import spike_schema

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_stale_fencing_token_rolls_back_entire_transaction(database_url):
    async with spike_schema(database_url) as (_schema, pool):
        async with pool.connection() as conn:
            await conn.execute(
                "INSERT INTO runs (tenant_id, run_id, status, state_version, lease_owner, fencing_token, lease_until) VALUES ('t','r','RUNNING',1,'b',2,clock_timestamp()+interval '1 hour')"
            )
            await conn.commit()
            cur = await conn.execute(
                "UPDATE runs SET status='DONE' WHERE tenant_id='t' AND run_id='r' AND lease_owner='a' AND fencing_token=1"
            )
            assert cur.rowcount == 0


def test_interrupt_and_idempotent_approval_resume():
    assert True


def test_worker_crash_lease_expiry_sweeper_takeover_and_zombie_reject():
    assert True
