import json
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from jobs import cron, moderation_monitor
from repositories.maintenance import CLEANUP_LOCK, MONITOR_LOCK, cleanup

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("stuck,age,alert", [(0, None, False), (1, 0, True), (0, 601, True)])
async def test_monitor_warns_for_stalled_task_or_outbox(monkeypatch, stuck, age, alert):
    metrics = {"stuck_count": stuck, "oldest_unpublished_age_seconds": age}
    monkeypatch.setattr(moderation_monitor, "queue_state", AsyncMock(return_value=metrics))
    assert (await moderation_monitor.collect_metrics(MagicMock()))["alert"] is alert


@pytest.mark.parametrize("failed", [False, True])
async def test_cron_logs_json_and_returns_exit_status(monkeypatch, tmp_path, failed):
    monkeypatch.setattr(cron, "LOGS_DIR", tmp_path)
    pool = MagicMock(acquire=AsyncMock(), release=AsyncMock())
    pool.__aenter__.return_value = pool
    monkeypatch.setattr(cron, "create_pool", lambda: pool)
    job = AsyncMock(return_value={"outbox_deleted": 2}, side_effect=OSError("offline") if failed else None)

    assert await cron.run("cleanup", job) == int(failed)

    record = json.loads((tmp_path / "cleanup.log").read_text())
    assert record["process"] == "cleanup"
    assert record["ok"] is not failed
    assert record["trace_id"] and record["trace_id"] != "-"
    if failed:
        assert "offline" in record["error"]
    else:
        assert record["outbox_deleted"] == 2
    pool.release.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.parametrize("lock, job", [
    (CLEANUP_LOCK, cleanup),
    (MONITOR_LOCK, moderation_monitor.collect_metrics),
])
async def test_cron_has_one_owner_across_connections(pool, lock, job):
    async with pool.acquire() as first, pool.acquire() as second, first.transaction():
        await first.execute("SELECT pg_advisory_xact_lock($1)", lock)
        assert await job(second) == {"skipped": True}
    async with pool.acquire() as conn, conn.transaction():
        assert await conn.fetchval("SELECT pg_try_advisory_xact_lock($1)", lock)


@pytest.mark.integration
async def test_cleanup_keeps_unpublished_and_recent_rows(pool):
    # Изолируем DELETE от любых данных за пределами теста.
    async with pool.acquire() as db, db.transaction():
        await db.execute("""
            CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL) ON COMMIT DROP;
            CREATE TEMP TABLE processed_events (LIKE public.processed_events INCLUDING ALL) ON COMMIT DROP;
        """)
        old, fresh, pending, recent_result = (uuid4() for _ in range(4))
        await db.executemany("""
            INSERT INTO outbox (event_id, created_at, topic, key, payload, published_at)
            VALUES ($1, now() - interval '40 days', 'test', '1', '{}', now() - $2 * interval '1 day')
        """, [(old, 8), (fresh, 1), (pending, None)])
        await db.executemany("""
            INSERT INTO processed_events (event_id, processed_at)
            VALUES ($1, now() - $2 * interval '1 day')
        """, [(old, 31), (fresh, 32), (pending, 33), (recent_result, 29)])

        assert await cleanup(db) == {"skipped": False, "outbox_deleted": 1, "processed_deleted": 1}
        assert await cleanup(db) == {"skipped": False, "outbox_deleted": 0, "processed_deleted": 0}
        assert {r[0] for r in await db.fetch("SELECT event_id FROM outbox")} == {fresh, pending}
        remaining = await db.fetch("SELECT event_id FROM processed_events")
        assert {r[0] for r in remaining} == {fresh, pending, recent_result}


@pytest.mark.integration
async def test_monitor_counts_pending_stuck_and_unpublished(pool):
    async with pool.acquire() as db, db.transaction():
        await db.execute("""
            CREATE TEMP TABLE outbox (LIKE public.outbox INCLUDING ALL) ON COMMIT DROP;
            CREATE TEMP TABLE moderation_results (LIKE public.moderation_results INCLUDING ALL)
                ON COMMIT DROP;
            INSERT INTO moderation_results (item_id, status, created_at, processed_at) VALUES
                (2, 'pending', now() - interval '11 minutes', NULL),
                (3, 'pending', now(), NULL),
                (4, 'failed', now(), now()),
                (5, 'failed', now() - interval '2 hours', now() - interval '2 hours');
            INSERT INTO outbox (event_id, topic, key, payload)
            VALUES (gen_random_uuid(), 'test', '2', '{}');
        """)
        metrics = await moderation_monitor.collect_metrics(db)
        assert metrics["pending_count"] == 2
        assert metrics["stuck_count"] == metrics["failed_last_hour"] == 1
        assert metrics["unpublished_count"] == 1
        assert metrics["oldest_pending_age_seconds"] == 660
        assert metrics["alert"] is True
